/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Modified by Datazip Inc. in 2026
 */

package io.olake.fusion.perf.core;

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.catalog.TableIdentifier;

import java.io.IOException;
import java.net.CookieManager;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * The Fusion REST calls the perf tools need: login, a table's optimizing processes (Runs), and
 * plain calls for the benchmark's setup.
 */
public final class FusionApi {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final String baseUrl;
  private final String user;
  private final String password;
  private final HttpClient http =
      HttpClient.newBuilder()
          .cookieHandler(new CookieManager())
          .connectTimeout(Duration.ofSeconds(10))
          .build();
  private boolean loggedIn;

  public FusionApi(String baseUrl, String user, String password) {
    this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
    this.user = user;
    this.password = password;
  }

  /**
   * The table's latest Minor, Major and Full runs (at most 100), as Fusion lists them.
   *
   * @throws PerfException when Fusion does not answer or does not know the table yet
   */
  public List<FusionProcess> optimizingProcesses(String catalog, TableIdentifier table) {
    List<FusionProcess> processes = new ArrayList<>();
    for (JsonNode item : optimizingProcessesJson(catalog, table)) {
      processes.add(
          new FusionProcess(
              item.path("processId").asText(),
              item.path("optimizingType").asText(),
              item.path("status").asText(),
              item.path("duration").asLong(),
              item.path("startTime").asLong(),
              item.path("finishTime").asLong(),
              item.path("failReason").isNull() ? null : item.path("failReason").asText(null)));
    }
    return processes;
  }

  /**
   * The same runs as {@link #optimizingProcesses}, as Fusion returns them, with their summaries.
   *
   * @throws PerfException when Fusion does not answer or does not know the table yet
   */
  public JsonNode optimizingProcessesJson(String catalog, TableIdentifier table) {
    String path =
        "/api/ams/v1/tables/catalogs/"
            + encode(catalog)
            + "/dbs/"
            + encode(table.namespace().toString())
            + "/tables/"
            + encode(table.name())
            + "/optimizing-processes?type=MINOR,MAJOR,FULL&page=1&pageSize=100";
    JsonNode body = parse(send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET()), path);
    return body.path("result").path("list");
  }

  /**
   * The table's health at every snapshot Fusion checked in the last 7 days, oldest first: score,
   * each check's value and the compaction run that committed the snapshot (GET .../health-history).
   *
   * @throws PerfException when Fusion does not answer or does not know the table yet
   */
  public JsonNode healthHistory(String catalog, TableIdentifier table) {
    return get(
        "/api/ams/v1/tables/catalogs/"
            + encode(catalog)
            + "/dbs/"
            + encode(table.namespace().toString())
            + "/tables/"
            + encode(table.name())
            + "/health-history?days=7");
  }

  /** GETs {@code path} (under the server's base URL) and returns the body's "result". */
  public JsonNode get(String path) {
    return parse(send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET()), path)
        .path("result");
  }

  /** Sends {@code method} with a JSON body (or none) and returns the body's "result". */
  public JsonNode call(String method, String path, String jsonBody) {
    HttpRequest.Builder request =
        HttpRequest.newBuilder(URI.create(baseUrl + path))
            .header("Content-Type", "application/json")
            .method(
                method,
                jsonBody == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(jsonBody));
    return parse(send(request), path).path("result");
  }

  private String send(HttpRequest.Builder request) {
    if (!loggedIn) {
      login();
    }
    HttpRequest built =
        request.header("X-Request-Source", "Web").timeout(Duration.ofSeconds(30)).build();
    try {
      return call(built);
    } catch (SessionExpiredException e) {
      // Fusion keeps sessions in memory: after a Fusion restart, log in again once
      login();
      return call(built);
    }
  }

  private void login() {
    loggedIn = false;
    String body = "{\"user\":\"" + json(user) + "\",\"password\":\"" + json(password) + "\"}";
    try {
      call(
          HttpRequest.newBuilder(URI.create(baseUrl + "/api/ams/v1/login"))
              .header("X-Request-Source", "Web")
              .header("Content-Type", "application/json")
              .timeout(Duration.ofSeconds(30))
              .POST(HttpRequest.BodyPublishers.ofString(body))
              .build());
    } catch (SessionExpiredException e) {
      throw new PerfException("Fusion login failed: " + e.getMessage());
    }
    loggedIn = true;
  }

  /**
   * Fusion answers HTTP 200 for its own errors too, with the error in the body's "code"
   * (DashboardServer.handleException): a body code other than 200 is a failure, 403 an expired
   * session.
   */
  private String call(HttpRequest request) {
    HttpResponse<String> response;
    try {
      response = http.send(request, HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new PerfException("Fusion call failed: " + request.uri() + ": " + describe(e));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PerfException("Fusion call interrupted: " + request.uri());
    }
    if (response.statusCode() != 200) {
      throw new PerfException(
          "Fusion returned HTTP " + response.statusCode() + " for " + request.uri().getPath());
    }
    JsonNode body = parse(response.body(), request.uri().getPath());
    int code = body.path("code").asInt(200);
    if (code == 403) {
      loggedIn = false;
      throw new SessionExpiredException(body.path("message").asText());
    }
    if (code != 200) {
      throw new PerfException(
          "Fusion error "
              + code
              + " for "
              + request.uri().getPath()
              + ": "
              + body.path("message").asText());
    }
    return response.body();
  }

  private static JsonNode parse(String body, String path) {
    try {
      return MAPPER.readTree(body);
    } catch (JsonProcessingException e) {
      throw new PerfException(
          "Fusion returned invalid JSON for " + path + ": " + e.getOriginalMessage());
    }
  }

  /** Fusion's "Please login first" (body code 403). */
  private static final class SessionExpiredException extends PerfException {
    SessionExpiredException(String message) {
      super(message);
    }
  }

  private static String encode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  private static String json(String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"");
  }

  /** A connection refused has no message; name the exception instead. */
  private static String describe(Exception e) {
    return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
  }
}

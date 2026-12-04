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

package io.olake.fusion.benchmark;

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

/** The Fusion REST calls the benchmark needs: login and the table's Runs (R12). */
final class FusionApi {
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

  FusionApi(String baseUrl, String user, String password) {
    this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
    this.user = user;
    this.password = password;
  }

  /** Fusion credentials come from FUSION_USER and FUSION_PASSWORD (Kubernetes Secret, E16). */
  static FusionApi fromEnv(BenchmarkConfig config) {
    String user = System.getenv("FUSION_USER");
    String password = System.getenv("FUSION_PASSWORD");
    if (user == null || password == null) {
      throw new BenchmarkException("FUSION_USER and FUSION_PASSWORD must be set");
    }
    return new FusionApi(config.require("fusion.url"), user, password);
  }

  /** The latest Runs of the table, newest first, as optimizing-processes JSON. */
  String optimizingProcesses(String catalog, TableIdentifier table) {
    String path =
        "/api/ams/v1/tables/catalogs/"
            + encode(catalog)
            + "/dbs/"
            + encode(table.namespace().toString())
            + "/tables/"
            + encode(table.name())
            + "/optimizing-processes?page=1&pageSize=100";
    return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET());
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
      throw new BenchmarkException("Fusion login failed: " + e.getMessage());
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
      throw new BenchmarkException("Fusion call failed: " + request.uri() + ": " + describe(e));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BenchmarkException("Fusion call interrupted: " + request.uri());
    }
    if (response.statusCode() != 200) {
      throw new BenchmarkException(
          "Fusion returned HTTP " + response.statusCode() + " for " + request.uri().getPath());
    }
    JsonNode body = parse(response.body(), request);
    int code = body.path("code").asInt(200);
    if (code == 403) {
      loggedIn = false;
      throw new SessionExpiredException(body.path("message").asText());
    }
    if (code != 200) {
      throw new BenchmarkException(
          "Fusion error "
              + code
              + " for "
              + request.uri().getPath()
              + ": "
              + body.path("message").asText());
    }
    return response.body();
  }

  private static JsonNode parse(String body, HttpRequest request) {
    try {
      return MAPPER.readTree(body);
    } catch (JsonProcessingException e) {
      throw new BenchmarkException(
          "Fusion returned invalid JSON for "
              + request.uri().getPath()
              + ": "
              + e.getOriginalMessage());
    }
  }

  /** Fusion's "Please login first" (body code 403). */
  private static final class SessionExpiredException extends BenchmarkException {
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
  static String describe(Exception e) {
    return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
  }
}

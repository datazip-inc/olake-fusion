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

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Reads a Spark application's /stages JSON from its REST API (R12). */
final class SparkRest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final HttpClient HTTP =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

  private SparkRest() {}

  /** Stages with task details of the application behind the UI url. */
  static String stages(String uiUrl, String appId) {
    return get(uiUrl + "/api/v1/applications/" + appId + "/stages?details=true");
  }

  /** The id of the first application the UI serves (the optimizer serves one). */
  static String firstAppId(String uiUrl) {
    try {
      JsonNode apps = MAPPER.readTree(get(uiUrl + "/api/v1/applications"));
      if (!apps.has(0)) {
        throw new BenchmarkException("No Spark application at " + uiUrl);
      }
      return apps.get(0).path("id").asText();
    } catch (JsonProcessingException e) {
      throw new BenchmarkException("Invalid Spark applications JSON: " + e.getOriginalMessage());
    }
  }

  static String get(String url) {
    HttpRequest request =
        HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30)).GET().build();
    try {
      HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new BenchmarkException("GET " + url + " returned " + response.statusCode());
      }
      return response.body();
    } catch (IOException e) {
      throw new BenchmarkException("GET " + url + " failed: " + describe(e));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BenchmarkException("GET " + url + " interrupted");
    }
  }

  /** A connection refused has no message; name the exception instead. */
  static String describe(Exception e) {
    return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
  }
}

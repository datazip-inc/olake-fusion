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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Fusion answers HTTP 200 with the error in the body's "code" (DashboardServer.handleException).
 */
class TestFusionApi {
  private static final TableIdentifier TABLE = TableIdentifier.of("tpch", "lineitem");
  private static final String OK_PROCESSES =
      "{\"message\":\"success\",\"code\":200,\"result\":{\"list\":[],\"total\":0}}";

  private HttpServer server;

  @AfterEach
  void stop() {
    if (server != null) {
      server.stop(0);
    }
  }

  @Test
  void rejectedLoginFails() throws IOException {
    start(
        exchange ->
            reply(
                exchange,
                exchange.getRequestURI().getPath().endsWith("/login")
                    ? "{\"message\":\"invalid user admin or password!\",\"code\":500}"
                    : OK_PROCESSES));
    FusionApi api = new FusionApi(url(), "admin", "wrong");

    BenchmarkException e =
        assertThrows(BenchmarkException.class, () -> api.optimizingProcesses("bench", TABLE));

    assertTrue(e.getMessage().contains("invalid user admin or password"), e.getMessage());
  }

  @Test
  void expiredSessionLogsInAgain() throws IOException {
    AtomicInteger logins = new AtomicInteger();
    AtomicInteger calls = new AtomicInteger();
    start(
        exchange -> {
          if (exchange.getRequestURI().getPath().endsWith("/login")) {
            logins.incrementAndGet();
            reply(exchange, "{\"message\":\"success\",\"code\":200,\"result\":\"\"}");
          } else {
            // the first call after the first login finds the session gone (Fusion restarted)
            reply(
                exchange,
                calls.incrementAndGet() == 1
                    ? "{\"message\":\"Please login first\",\"code\":403}"
                    : OK_PROCESSES);
          }
        });
    FusionApi api = new FusionApi(url(), "admin", "password");

    String body = api.optimizingProcesses("bench", TABLE);

    assertEquals(OK_PROCESSES, body);
    assertEquals(2, logins.get());
  }

  private interface Handler {
    void handle(HttpExchange exchange) throws IOException;
  }

  private void start(Handler handler) throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", handler::handle);
    server.start();
  }

  private String url() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  private static void reply(HttpExchange exchange, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(200, bytes.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(bytes);
    }
  }
}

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

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * The Spark optimizer's executor pods, read once with kubectl. The pods of executors that already
 * ended are listed only when Spark keeps them ({@code
 * spark.kubernetes.executor.deleteOnTermination=false}, set in the integration-test stack).
 */
public final class ExecutorPods {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String EXECUTOR_CONTAINER = "spark-kubernetes-executor";

  /** One executor pod: its requested cores and when its executor container ran. */
  public static final class Pod {
    private final String name;
    private final double cores;
    private final Instant started;
    private final Instant finished;
    private final boolean oomKilled;

    Pod(String name, double cores, Instant started, Instant finished, boolean oomKilled) {
      this.name = name;
      this.cores = cores;
      this.started = started;
      this.finished = finished;
      this.oomKilled = oomKilled;
    }

    public String name() {
      return name;
    }

    /** The container's CPU request, in cores. */
    public double cores() {
      return cores;
    }

    public Instant started() {
      return started;
    }

    /** When the container ended, or null while it runs. */
    public Instant finished() {
      return finished;
    }

    public boolean oomKilled() {
      return oomKilled;
    }
  }

  private final Kubectl kubectl;

  public ExecutorPods(Kubectl kubectl) {
    this.kubectl = kubectl;
  }

  /** The executor pods whose container has started, running or ended. */
  public List<Pod> list() {
    return parse(kubectl.run("get", "pods", "-l", "spark-role=executor", "-o", "json"));
  }

  static List<Pod> parse(String json) {
    List<Pod> pods = new ArrayList<>();
    JsonNode root;
    try {
      root = MAPPER.readTree(json);
    } catch (IOException e) {
      throw new PerfException("kubectl returned no pod list: " + e.getMessage(), e);
    }
    for (JsonNode item : root.path("items")) {
      String name = item.path("metadata").path("name").asText();
      JsonNode spec = container(item.path("spec").path("containers"));
      JsonNode status = container(item.path("status").path("containerStatuses"));
      if (spec == null || status == null) {
        continue;
      }
      JsonNode running = status.path("state").path("running");
      JsonNode terminated = status.path("state").path("terminated");
      Instant started;
      Instant finished = null;
      boolean oomKilled = false;
      if (running.has("startedAt")) {
        started = Instant.parse(running.path("startedAt").asText());
      } else if (terminated.has("startedAt")) {
        started = Instant.parse(terminated.path("startedAt").asText());
        finished = Instant.parse(terminated.path("finishedAt").asText());
        oomKilled = "OOMKilled".equals(terminated.path("reason").asText());
      } else {
        continue;
      }
      double cores = cores(spec.path("resources").path("requests").path("cpu").asText(""));
      pods.add(new Pod(name, cores, started, finished, oomKilled));
    }
    return pods;
  }

  /** The executor's container, or the first one; null when there is none. */
  private static JsonNode container(JsonNode containers) {
    for (JsonNode container : containers) {
      if (EXECUTOR_CONTAINER.equals(container.path("name").asText())) {
        return container;
      }
    }
    return containers.size() > 0 ? containers.get(0) : null;
  }

  /** A Kubernetes CPU quantity ({@code 1}, {@code 0.5}, {@code 500m}) in cores; 0 when unset. */
  static double cores(String quantity) {
    if (quantity.isEmpty()) {
      return 0;
    }
    try {
      return quantity.endsWith("m")
          ? Double.parseDouble(quantity.substring(0, quantity.length() - 1)) / 1000
          : Double.parseDouble(quantity);
    } catch (NumberFormatException e) {
      throw new PerfException("Unexpected CPU request: " + quantity, e);
    }
  }
}

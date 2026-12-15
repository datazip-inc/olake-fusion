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

import java.util.HashMap;
import java.util.Map;

/** The Helm Fusion optimizer's compaction resources (R14). */
public final class OptimizerResources {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String SPARK_DEFAULTS = "spark-defaults.conf";

  private OptimizerResources() {}

  /**
   * Reads the resource keys from the optimizer's ConfigMap (spark-defaults.conf) and Deployment
   * (--conf arguments, which win, and the optimizer container's requests and limits), both as
   * Kubernetes JSON.
   */
  public static Map<String, String> read(String configMapJson, String deploymentJson) {
    Map<String, String> resources = new HashMap<>();
    JsonNode configMap = parse(configMapJson);
    String defaults = configMap.path("data").path(SPARK_DEFAULTS).asText("");
    for (String line : defaults.split("\n")) {
      String trimmed = line.trim();
      if (trimmed.isEmpty() || trimmed.startsWith("#")) {
        continue;
      }
      // spark-defaults.conf: key, whitespace, value
      String[] keyValue = trimmed.split("\\s+", 2);
      resources.put(keyValue[0], keyValue.length > 1 ? keyValue[1].trim() : "");
    }

    JsonNode container = optimizerContainer(parse(deploymentJson));
    JsonNode args = container.path("args");
    for (int i = 0; i + 1 < args.size(); i++) {
      if ("--conf".equals(args.get(i).asText())) {
        String[] keyValue = args.get(i + 1).asText().split("=", 2);
        resources.put(keyValue[0], keyValue.length > 1 ? keyValue[1] : "");
      }
    }
    putPodResources(resources, container.path("resources"));
    return resources;
  }

  /** The container that runs spark-submit; the first one when none does. */
  private static JsonNode optimizerContainer(JsonNode deployment) {
    JsonNode containers = deployment.path("spec").path("template").path("spec").path("containers");
    for (JsonNode container : containers) {
      if (container.path("command").toString().contains("spark-submit")) {
        return container;
      }
    }
    return containers.path(0);
  }

  /** Kubernetes requests and limits as written, under pod.cpu.request and so on. */
  static void putPodResources(Map<String, String> resources, JsonNode containerResources) {
    for (String kind : new String[] {"requests", "limits"}) {
      JsonNode values = containerResources.path(kind);
      String suffix = "requests".equals(kind) ? "request" : "limit";
      for (String resource : new String[] {"cpu", "memory"}) {
        if (values.has(resource)) {
          resources.put("pod." + resource + "." + suffix, values.get(resource).asText());
        }
      }
    }
  }

  static JsonNode parse(String json) {
    try {
      return MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new BenchmarkException("Invalid Kubernetes object JSON: " + e.getOriginalMessage());
    }
  }
}

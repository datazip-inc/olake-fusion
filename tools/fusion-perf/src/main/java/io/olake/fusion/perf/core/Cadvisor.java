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

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The kubelet's cAdvisor metrics of one node, read through the API server ({@code get --raw
 * /api/v1/nodes/<node>/proxy/metrics/cadvisor}): a container's CPU-seconds counter and memory
 * working set. cAdvisor drops a container's series once it stops.
 */
final class Cadvisor {
  private static final String CPU = "container_cpu_usage_seconds_total";
  private static final String MEMORY = "container_memory_working_set_bytes";
  private static final Pattern LABEL = Pattern.compile("(\\w+)=\"((?:[^\"\\\\]|\\\\.)*)\"");

  /** One container's two series; a value is null when cAdvisor has no series for it. */
  static final class Usage {
    private Double cpuSeconds;
    private Long workingSetBytes;

    /** CPU-seconds the container used since it started. */
    Double cpuSeconds() {
      return cpuSeconds;
    }

    /** The container's memory working set (what the kubelet compares with the memory limit). */
    Long workingSetBytes() {
      return workingSetBytes;
    }
  }

  private Cadvisor() {}

  /** The raw metrics of one node. */
  static String read(Kubectl kubectl, String node) {
    return kubectl.run("get", "--raw", "/api/v1/nodes/" + node + "/proxy/metrics/cadvisor");
  }

  /**
   * The usage of the wanted containers, by pod name.
   *
   * @param containerByPod the container to read of each wanted pod
   */
  static Map<String, Usage> parse(String metrics, Map<String, String> containerByPod) {
    Map<String, Usage> usage = new HashMap<>();
    for (String line : metrics.split("\n")) {
      boolean isCpu = line.startsWith(CPU + "{");
      boolean isMemory = line.startsWith(MEMORY + "{");
      if (!isCpu && !isMemory) {
        continue;
      }
      int close = line.lastIndexOf('}');
      Map<String, String> labels = labels(line.substring(line.indexOf('{') + 1, close));
      String pod = labels.get("pod");
      String container = containerByPod.get(pod);
      if (container == null || !container.equals(labels.get("container"))) {
        continue;
      }
      String value = line.substring(close + 1).trim().split("\\s+")[0];
      Usage podUsage = usage.computeIfAbsent(pod, any -> new Usage());
      if (isCpu) {
        podUsage.cpuSeconds = Double.parseDouble(value);
      } else {
        podUsage.workingSetBytes = (long) Double.parseDouble(value);
      }
    }
    return usage;
  }

  private static Map<String, String> labels(String text) {
    Map<String, String> labels = new HashMap<>();
    Matcher matcher = LABEL.matcher(text);
    while (matcher.find()) {
      labels.put(matcher.group(1), matcher.group(2));
    }
    return labels;
  }
}

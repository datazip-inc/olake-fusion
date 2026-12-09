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
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The Spark optimizer's driver container, read from the kubelet's cAdvisor metrics: its CPU-seconds
 * counter and its memory working set at one moment. The driver serves every run, so a run's usage
 * is the difference between a reading before it and one after it.
 */
public final class DriverPod {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CPU = "container_cpu_usage_seconds_total";
  private static final String MEMORY = "container_memory_working_set_bytes";
  private static final Pattern LABEL = Pattern.compile("(\\w+)=\"((?:[^\"\\\\]|\\\\.)*)\"");

  /** The driver container's counters at one moment. */
  public static final class Reading {
    private final String pod;
    private final Instant at;
    private final double cpuSeconds;
    private final long workingSetBytes;

    Reading(String pod, Instant at, double cpuSeconds, long workingSetBytes) {
      this.pod = pod;
      this.at = at;
      this.cpuSeconds = cpuSeconds;
      this.workingSetBytes = workingSetBytes;
    }

    public String pod() {
      return pod;
    }

    /** When the tool read it. */
    public Instant at() {
      return at;
    }

    /** CPU-seconds the container used since it started. */
    public double cpuSeconds() {
      return cpuSeconds;
    }

    /** The container's memory working set (what the kubelet compares with the memory limit). */
    public long workingSetBytes() {
      return workingSetBytes;
    }
  }

  private final Kubectl kubectl;

  public DriverPod(Kubectl kubectl) {
    this.kubectl = kubectl;
  }

  /** Reads the running driver's counters now. */
  public Reading read() {
    String[] driver =
        locate(
            kubectl.run(
                "get",
                "pods",
                "-l",
                "spark-role=driver",
                "--field-selector=status.phase=Running",
                "-o",
                "json"));
    Instant at = Instant.now();
    String metrics =
        kubectl.run("get", "--raw", "/api/v1/nodes/" + driver[1] + "/proxy/metrics/cadvisor");
    return parse(metrics, driver[0], driver[2], at);
  }

  /** The one running driver pod's name, node and main container. */
  static String[] locate(String json) {
    JsonNode items;
    try {
      items = MAPPER.readTree(json).path("items");
    } catch (IOException e) {
      throw new PerfException("kubectl returned no pod list: " + e.getMessage(), e);
    }
    if (items.size() != 1) {
      throw new PerfException("expected one running driver pod, found " + items.size());
    }
    JsonNode pod = items.get(0);
    return new String[] {
      pod.path("metadata").path("name").asText(),
      pod.path("spec").path("nodeName").asText(),
      pod.path("spec").path("containers").path(0).path("name").asText()
    };
  }

  /** The driver container's two series from the cAdvisor text format. */
  static Reading parse(String metrics, String pod, String container, Instant at) {
    Double cpu = null;
    Long memory = null;
    for (String line : metrics.split("\n")) {
      boolean isCpu = line.startsWith(CPU + "{");
      boolean isMemory = line.startsWith(MEMORY + "{");
      if (!isCpu && !isMemory) {
        continue;
      }
      int close = line.lastIndexOf('}');
      Map<String, String> labels = labels(line.substring(line.indexOf('{') + 1, close));
      if (!pod.equals(labels.get("pod")) || !container.equals(labels.get("container"))) {
        continue;
      }
      String value = line.substring(close + 1).trim().split("\\s+")[0];
      if (isCpu) {
        cpu = Double.parseDouble(value);
      } else {
        memory = (long) Double.parseDouble(value);
      }
    }
    if (cpu == null || memory == null) {
      throw new PerfException("cAdvisor has no metrics for " + pod + "/" + container);
    }
    return new Reading(pod, at, cpu, memory);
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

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
import java.util.Map;

/**
 * The Spark optimizer's driver container: its CPU-seconds counter at one moment, from the kubelet's
 * cAdvisor metrics. The driver serves every run, so a run's CPU is the difference between a reading
 * before it and one after it. Its memory is sampled during the run ({@link MemorySampler}).
 */
public final class DriverPod {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** The driver container's CPU counter at one moment. */
  public static final class Reading {
    private final String pod;
    private final Instant at;
    private final double cpuSeconds;

    Reading(String pod, Instant at, double cpuSeconds) {
      this.pod = pod;
      this.at = at;
      this.cpuSeconds = cpuSeconds;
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
  }

  private final Kubectl kubectl;

  public DriverPod(Kubectl kubectl) {
    this.kubectl = kubectl;
  }

  /** Reads the running driver's counter now. */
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
    return parse(Cadvisor.read(kubectl, driver[1]), driver[0], driver[2], at);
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

  /** The driver container's CPU counter from the cAdvisor text format. */
  static Reading parse(String metrics, String pod, String container, Instant at) {
    Cadvisor.Usage usage = Cadvisor.parse(metrics, Map.of(pod, container)).get(pod);
    if (usage == null || usage.cpuSeconds() == null) {
      throw new PerfException("cAdvisor has no CPU metrics for " + pod + "/" + container);
    }
    return new Reading(pod, at, usage.cpuSeconds());
  }
}

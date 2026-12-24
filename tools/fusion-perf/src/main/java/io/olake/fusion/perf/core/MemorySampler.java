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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Samples the memory working set of the Spark optimizer's running driver and executor containers,
 * and the executors' CPU-seconds counters, at a fixed interval, from the kubelet's cAdvisor metrics
 * of every node they run on. A sample that cannot be read is skipped. Samples are moments: a spike
 * between two of them, such as the one that gets an executor OOMKilled, is not seen.
 */
public final class MemorySampler {
  private static final Logger LOG = LoggerFactory.getLogger(MemorySampler.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String EXECUTOR_CONTAINER = "spark-kubernetes-executor";

  /** The containers' working sets, and the executors' CPU counters, at one moment. */
  public static final class Sample {
    private final Instant at;
    private final Long driverBytes;
    private final Map<String, Long> executorBytes;
    private final Map<String, Double> executorCpuSeconds;

    Sample(
        Instant at,
        Long driverBytes,
        Map<String, Long> executorBytes,
        Map<String, Double> executorCpuSeconds) {
      this.at = at;
      this.driverBytes = driverBytes;
      this.executorBytes = Collections.unmodifiableMap(executorBytes);
      this.executorCpuSeconds = Collections.unmodifiableMap(executorCpuSeconds);
    }

    public Instant at() {
      return at;
    }

    /** The driver's working set, or null when no driver was running. */
    public Long driverBytes() {
      return driverBytes;
    }

    /** Each running executor pod's working set, by pod name. */
    public Map<String, Long> executorBytes() {
      return executorBytes;
    }

    /** Each running executor pod's CPU-seconds since its container started, by pod name. */
    public Map<String, Double> executorCpuSeconds() {
      return executorCpuSeconds;
    }
  }

  private final Kubectl kubectl;
  private final Duration interval;
  private final List<Sample> samples = Collections.synchronizedList(new ArrayList<>());
  private ScheduledExecutorService scheduler;
  private volatile boolean warned;

  public MemorySampler(Kubectl kubectl, Duration interval) {
    this.kubectl = kubectl;
    this.interval = interval;
  }

  /** Starts sampling in the background, from now; drops the samples of an earlier start. */
  public synchronized void start() {
    stop();
    samples.clear();
    warned = false;
    scheduler =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "memory-sampler");
              thread.setDaemon(true);
              return thread;
            });
    scheduler.scheduleWithFixedDelay(
        this::sampleQuietly, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
  }

  /** Stops sampling and returns the samples taken since {@link #start}, oldest first. */
  public synchronized List<Sample> stop() {
    if (scheduler != null) {
      scheduler.shutdownNow();
      try {
        scheduler.awaitTermination(1, TimeUnit.MINUTES);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      scheduler = null;
    }
    synchronized (samples) {
      return List.copyOf(samples);
    }
  }

  /** The samples taken since {@link #start}, oldest first, while sampling goes on. */
  public List<Sample> samples() {
    synchronized (samples) {
      return List.copyOf(samples);
    }
  }

  private void sampleQuietly() {
    try {
      samples.add(sample());
    } catch (RuntimeException e) {
      if (!warned) {
        warned = true;
        LOG.warn("memory not sampled (later failures are not logged): {}", e.getMessage());
      }
    }
  }

  /** One sample: the running Spark pods, then the cAdvisor metrics of each of their nodes. */
  Sample sample() {
    String pods =
        kubectl.run(
            "get",
            "pods",
            "-l",
            "spark-role",
            "--field-selector=status.phase=Running",
            "-o",
            "json");
    Instant at = Instant.now();
    Map<String, String> containerByPod = new HashMap<>();
    Map<String, String> roleByPod = new HashMap<>();
    Set<String> nodes = new LinkedHashSet<>();
    for (JsonNode pod : items(pods)) {
      String name = pod.path("metadata").path("name").asText();
      String role = pod.path("metadata").path("labels").path("spark-role").asText();
      String container = mainContainer(pod.path("spec").path("containers"), role);
      if (name.isEmpty() || container == null) {
        continue;
      }
      containerByPod.put(name, container);
      roleByPod.put(name, role);
      nodes.add(pod.path("spec").path("nodeName").asText());
    }
    Long driver = null;
    Map<String, Long> executors = new HashMap<>();
    Map<String, Double> executorCpu = new HashMap<>();
    for (String node : nodes) {
      Map<String, Cadvisor.Usage> usage =
          Cadvisor.parse(Cadvisor.read(kubectl, node), containerByPod);
      for (Map.Entry<String, Cadvisor.Usage> entry : usage.entrySet()) {
        boolean isDriver = "driver".equals(roleByPod.get(entry.getKey()));
        Double cpu = entry.getValue().cpuSeconds();
        if (!isDriver && cpu != null) {
          executorCpu.put(entry.getKey(), cpu);
        }
        Long bytes = entry.getValue().workingSetBytes();
        if (bytes == null) {
          continue;
        }
        if (isDriver) {
          driver = driver == null ? bytes : driver + bytes;
        } else {
          executors.put(entry.getKey(), bytes);
        }
      }
    }
    return new Sample(at, driver, executors, executorCpu);
  }

  private static JsonNode items(String json) {
    try {
      return MAPPER.readTree(json).path("items");
    } catch (IOException e) {
      throw new PerfException("kubectl returned no pod list: " + e.getMessage(), e);
    }
  }

  /** The executor's Spark container, or the driver's first container. */
  private static String mainContainer(JsonNode containers, String role) {
    if (containers.size() == 0) {
      return null;
    }
    if ("executor".equals(role)) {
      for (JsonNode container : containers) {
        if (EXECUTOR_CONTAINER.equals(container.path("name").asText())) {
          return EXECUTOR_CONTAINER;
        }
      }
    }
    return containers.get(0).path("name").asText();
  }
}

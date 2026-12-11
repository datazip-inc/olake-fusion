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

package io.olake.fusion.perf.regression;

import io.olake.fusion.perf.core.CompactionResult;
import io.olake.fusion.perf.core.CompactionType;
import io.olake.fusion.perf.core.PerfException;
import io.olake.fusion.perf.core.ResourceUsage;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Durations, resources and Q1 latencies of the last passing runs per type, and Q1's latency at Sn
 * of the same runs. Stored as one JSON file; CI keeps it as a GitHub artifact per branch. To start
 * a branch's baseline again, delete its artifact.
 */
public final class Baseline {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** One passing run of one type. */
  public static final class Entry {
    private final long durationMs;
    private final String commit;
    private final String date;
    private final ResourceUsage resources;
    private final Long queryMs;

    public Entry(
        long durationMs, String commit, String date, ResourceUsage resources, Long queryMs) {
      this.durationMs = durationMs;
      this.commit = commit;
      this.date = date;
      this.resources = resources;
      this.queryMs = queryMs;
    }

    public long durationMs() {
      return durationMs;
    }

    public String commit() {
      return commit;
    }

    public String date() {
      return date;
    }

    /** The run's executor resources, or null when they were not measured. */
    public ResourceUsage resources() {
      return resources;
    }

    /** Q1's latency after the run, or null when it was not run. */
    public Long queryMs() {
      return queryMs;
    }
  }

  private final Map<CompactionType, List<Entry>> history;
  private final List<Long> snQueryMs;

  private Baseline(Map<CompactionType, List<Entry>> history, List<Long> snQueryMs) {
    Map<CompactionType, List<Entry>> copy = new EnumMap<>(CompactionType.class);
    history.forEach((type, entries) -> copy.put(type, List.copyOf(entries)));
    this.history = Collections.unmodifiableMap(copy);
    this.snQueryMs = List.copyOf(snQueryMs);
  }

  /** An empty baseline: every type is a first run. */
  public static Baseline empty() {
    return new Baseline(Map.of(), List.of());
  }

  /**
   * Reads the file, or returns empty when it does not exist (no baseline yet).
   *
   * @throws PerfException when the file exists but cannot be read
   */
  public static Optional<Baseline> read(Path file) {
    if (!Files.exists(file)) {
      return Optional.empty();
    }
    try {
      JsonNode root = MAPPER.readTree(Files.readString(file));
      Map<CompactionType, List<Entry>> history = new EnumMap<>(CompactionType.class);
      root.path("history")
          .fields()
          .forEachRemaining(
              field -> {
                List<Entry> entries = new ArrayList<>();
                for (JsonNode entry : field.getValue()) {
                  JsonNode resources = entry.path("resources");
                  entries.add(
                      new Entry(
                          entry.path("durationMs").asLong(),
                          entry.path("commit").asText(),
                          entry.path("date").asText(),
                          resources.isObject() ? resources(resources) : null,
                          entry.hasNonNull("queryMs") ? entry.path("queryMs").asLong() : null));
                }
                history.put(CompactionType.parse(field.getKey()), entries);
              });
      List<Long> snQueryMs = new ArrayList<>();
      root.path("snQueryMs").forEach(value -> snQueryMs.add(value.asLong()));
      return Optional.of(new Baseline(history, snQueryMs));
    } catch (IOException | RuntimeException e) {
      throw new PerfException("Failed to read baseline " + file + ": " + e.getMessage(), e);
    }
  }

  /** How many passing runs of the type the baseline holds. */
  public int runs(CompactionType type) {
    return history.getOrDefault(type, List.of()).size();
  }

  /** The median duration of the type's passing runs, or empty when there are none. */
  public Optional<Double> median(CompactionType type) {
    List<Double> durations = new ArrayList<>();
    history
        .getOrDefault(type, List.of())
        .forEach(entry -> durations.add((double) entry.durationMs()));
    return median(durations);
  }

  /** The median Q1 latency after the type's passing runs that ran it, or empty when none did. */
  public Optional<Double> queryMedian(CompactionType type) {
    List<Double> values = new ArrayList<>();
    for (Entry entry : history.getOrDefault(type, List.of())) {
      if (entry.queryMs() != null) {
        values.add((double) entry.queryMs());
      }
    }
    return median(values);
  }

  /** How many passing runs timed Q1 at Sn. */
  public int snQueryRuns() {
    return snQueryMs.size();
  }

  /** The median Q1 latency at Sn of the passing runs, or empty when none ran it. */
  public Optional<Double> snQueryMedian() {
    List<Double> values = new ArrayList<>();
    snQueryMs.forEach(value -> values.add((double) value));
    return median(values);
  }

  /**
   * The median of one resource over the type's passing runs that measured it, or empty when none
   * did. {@code metric} gives null for a resource a run did not measure (the driver's).
   */
  public Optional<Double> resourceMedian(
      CompactionType type, Function<ResourceUsage, ? extends Number> metric) {
    List<Double> values = new ArrayList<>();
    for (Entry entry : history.getOrDefault(type, List.of())) {
      Number value = entry.resources() == null ? null : metric.apply(entry.resources());
      if (value != null) {
        values.add(value.doubleValue());
      }
    }
    return median(values);
  }

  private static Optional<Double> median(List<Double> values) {
    if (values.isEmpty()) {
      return Optional.empty();
    }
    List<Double> sorted = new ArrayList<>(values);
    Collections.sort(sorted);
    int middle = sorted.size() / 2;
    return Optional.of(
        sorted.size() % 2 == 1
            ? sorted.get(middle)
            : (sorted.get(middle - 1) + sorted.get(middle)) / 2.0);
  }

  /**
   * This baseline with one passing run added per type, and its Q1 latency at Sn (null: not run),
   * keeping the newest {@code keep} runs.
   */
  public Baseline withRun(
      List<CompactionResult> results, Long snQuery, String commit, String date, int keep) {
    Map<CompactionType, List<Entry>> updated = new EnumMap<>(CompactionType.class);
    history.forEach((type, entries) -> updated.put(type, new ArrayList<>(entries)));
    for (CompactionResult result : results) {
      List<Entry> entries = updated.computeIfAbsent(result.type(), any -> new ArrayList<>());
      entries.add(
          new Entry(result.durationMs(), commit, date, result.resources(), result.queryMs()));
      while (entries.size() > keep) {
        entries.remove(0);
      }
    }
    List<Long> sn = new ArrayList<>(snQueryMs);
    if (snQuery != null) {
      sn.add(snQuery);
      while (sn.size() > keep) {
        sn.remove(0);
      }
    }
    return new Baseline(updated, sn);
  }

  /** Writes the resources as baseline.json and results.json store them. */
  public static void putResources(ObjectNode node, ResourceUsage resources) {
    node.put("executors", resources.executors())
        .put("executorCoreSeconds", resources.executorCoreSeconds())
        .put("executorsOomKilled", resources.executorsOomKilled());
    if (resources.driverCpuSeconds() != null) {
      node.put("driverCpuSeconds", resources.driverCpuSeconds());
    }
    ResourceUsage.Memory memory = resources.memory();
    if (memory != null) {
      ObjectNode bytes = node.putObject("memoryBytes");
      putIfSet(bytes, "driverPeak", memory.driverPeak());
      putIfSet(bytes, "driverAvg", memory.driverAvg());
      putIfSet(bytes, "executorPeak", memory.executorPeak());
      putIfSet(bytes, "executorAvg", memory.executorAvg());
      putIfSet(bytes, "totalPeak", memory.totalPeak());
      putIfSet(bytes, "totalAvg", memory.totalAvg());
    }
  }

  private static void putIfSet(ObjectNode node, String key, Long value) {
    if (value != null) {
      node.put(key, value);
    }
  }

  /** Reads what {@link #putResources} wrote; the driver's CPU and the memory are optional. */
  private static ResourceUsage resources(JsonNode node) {
    JsonNode bytes = node.path("memoryBytes");
    ResourceUsage.Memory memory =
        bytes.isObject()
            ? new ResourceUsage.Memory(
                longOrNull(bytes, "driverPeak"),
                longOrNull(bytes, "driverAvg"),
                longOrNull(bytes, "executorPeak"),
                longOrNull(bytes, "executorAvg"),
                longOrNull(bytes, "totalPeak"),
                longOrNull(bytes, "totalAvg"))
            : null;
    return new ResourceUsage(
        node.path("executors").asInt(),
        node.path("executorCoreSeconds").asDouble(),
        node.path("executorsOomKilled").asInt(),
        List.of(),
        node.hasNonNull("driverCpuSeconds") ? node.path("driverCpuSeconds").asDouble() : null,
        memory);
  }

  private static Long longOrNull(JsonNode node, String key) {
    return node.hasNonNull(key) ? node.path(key).asLong() : null;
  }

  public void write(Path file) {
    ObjectNode root = MAPPER.createObjectNode();
    ObjectNode historyNode = root.putObject("history");
    history.forEach(
        (type, entries) -> {
          ArrayNode array = historyNode.putArray(type.name());
          for (Entry entry : entries) {
            ObjectNode node =
                array
                    .addObject()
                    .put("durationMs", entry.durationMs())
                    .put("commit", entry.commit())
                    .put("date", entry.date());
            if (entry.resources() != null) {
              putResources(node.putObject("resources"), entry.resources());
            }
            if (entry.queryMs() != null) {
              node.put("queryMs", entry.queryMs());
            }
          }
        });
    ArrayNode sn = root.putArray("snQueryMs");
    snQueryMs.forEach(sn::add);
    try {
      Files.createDirectories(file.toAbsolutePath().getParent());
      Files.writeString(file, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(root));
    } catch (IOException e) {
      throw new PerfException("Failed to write baseline " + file + ": " + e.getMessage(), e);
    }
  }
}

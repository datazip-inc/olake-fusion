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

import io.olake.fusion.perf.core.CompactionType;
import io.olake.fusion.perf.core.PerfException;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Durations of the last passing runs per type, and the fingerprint of the settings they were
 * measured with. Stored as one JSON file; CI keeps it as a GitHub artifact per branch.
 */
public final class Baseline {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** One passing run of one type. */
  public static final class Entry {
    private final long durationMs;
    private final String commit;
    private final String date;

    public Entry(long durationMs, String commit, String date) {
      this.durationMs = durationMs;
      this.commit = commit;
      this.date = date;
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
  }

  private final Map<String, String> fingerprint;
  private final Map<CompactionType, List<Entry>> history;

  private Baseline(Map<String, String> fingerprint, Map<CompactionType, List<Entry>> history) {
    this.fingerprint = Collections.unmodifiableMap(new LinkedHashMap<>(fingerprint));
    Map<CompactionType, List<Entry>> copy = new EnumMap<>(CompactionType.class);
    history.forEach((type, entries) -> copy.put(type, List.copyOf(entries)));
    this.history = Collections.unmodifiableMap(copy);
  }

  /** An empty baseline: every type is a first run. */
  public static Baseline empty(Map<String, String> fingerprint) {
    return new Baseline(fingerprint, Map.of());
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
      Map<String, String> fingerprint = new LinkedHashMap<>();
      root.path("fingerprint")
          .fields()
          .forEachRemaining(f -> fingerprint.put(f.getKey(), f.getValue().asText()));
      Map<CompactionType, List<Entry>> history = new EnumMap<>(CompactionType.class);
      root.path("history")
          .fields()
          .forEachRemaining(
              field -> {
                List<Entry> entries = new ArrayList<>();
                for (JsonNode entry : field.getValue()) {
                  entries.add(
                      new Entry(
                          entry.path("durationMs").asLong(),
                          entry.path("commit").asText(),
                          entry.path("date").asText()));
                }
                history.put(CompactionType.parse(field.getKey()), entries);
              });
      return Optional.of(new Baseline(fingerprint, history));
    } catch (IOException | RuntimeException e) {
      throw new PerfException("Failed to read baseline " + file + ": " + e.getMessage(), e);
    }
  }

  public boolean matches(Map<String, String> otherFingerprint) {
    return fingerprint.equals(otherFingerprint);
  }

  /** The median duration of the type's passing runs, or empty when there are none. */
  public Optional<Double> median(CompactionType type) {
    List<Long> durations = new ArrayList<>();
    history.getOrDefault(type, List.of()).forEach(entry -> durations.add(entry.durationMs()));
    if (durations.isEmpty()) {
      return Optional.empty();
    }
    Collections.sort(durations);
    int middle = durations.size() / 2;
    return Optional.of(
        durations.size() % 2 == 1
            ? durations.get(middle)
            : (durations.get(middle - 1) + durations.get(middle)) / 2.0);
  }

  /**
   * This baseline with one passing run added per type, keeping the newest {@code keep} runs. A
   * different fingerprint starts a new history.
   */
  public Baseline withRun(
      Map<String, String> runFingerprint,
      Map<CompactionType, Long> durations,
      String commit,
      String date,
      int keep) {
    Map<CompactionType, List<Entry>> updated = new EnumMap<>(CompactionType.class);
    if (matches(runFingerprint)) {
      history.forEach((type, entries) -> updated.put(type, new ArrayList<>(entries)));
    }
    durations.forEach(
        (type, duration) -> {
          List<Entry> entries = updated.computeIfAbsent(type, any -> new ArrayList<>());
          entries.add(new Entry(duration, commit, date));
          while (entries.size() > keep) {
            entries.remove(0);
          }
        });
    return new Baseline(runFingerprint, updated);
  }

  public void write(Path file) {
    ObjectNode root = MAPPER.createObjectNode();
    ObjectNode fingerprintNode = root.putObject("fingerprint");
    fingerprint.forEach(fingerprintNode::put);
    ObjectNode historyNode = root.putObject("history");
    history.forEach(
        (type, entries) -> {
          ArrayNode array = historyNode.putArray(type.name());
          for (Entry entry : entries) {
            array
                .addObject()
                .put("durationMs", entry.durationMs())
                .put("commit", entry.commit())
                .put("date", entry.date());
          }
        });
    try {
      Files.createDirectories(file.toAbsolutePath().getParent());
      Files.writeString(file, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(root));
    } catch (IOException e) {
      throw new PerfException("Failed to write baseline " + file + ": " + e.getMessage(), e);
    }
  }
}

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

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** Usage of a compaction run from Spark REST /stages JSON (R12). */
public final class SparkUsage {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Spark REST dates, for example 2026-11-30T10:00:00.000GMT. */
  private static final DateTimeFormatter LAUNCH_TIME =
      DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'GMT'").withZone(ZoneOffset.UTC);

  private SparkUsage() {}

  /** Usage over the stages whose description matches the filter. */
  public static Usage fromStages(String stagesJson, Predicate<String> stageDescriptionFilter) {
    List<long[]> events = new ArrayList<>();
    Set<String> executors = new HashSet<>();
    Map<String, Long> peakMemory = new HashMap<>();
    for (JsonNode stage : readTree(stagesJson)) {
      JsonNode description = stage.get("description");
      if (!stageDescriptionFilter.test(description == null ? null : description.asText())) {
        continue;
      }
      for (JsonNode task : stage.path("tasks")) {
        String executor = task.path("executorId").asText();
        long start =
            LAUNCH_TIME.parse(task.path("launchTime").asText(), Instant::from).toEpochMilli();
        long end = start + task.path("duration").asLong();
        events.add(new long[] {start, 1});
        events.add(new long[] {end, -1});
        executors.add(executor);
        peakMemory.merge(
            executor, task.path("taskMetrics").path("peakExecutionMemory").asLong(), Math::max);
      }
    }
    return new Usage(
        executors.size(),
        peakConcurrency(events),
        peakMemory.values().stream().mapToLong(Long::longValue).sum());
  }

  /** Highest number of tasks running at once; a task ending frees its core before one starts. */
  private static int peakConcurrency(List<long[]> events) {
    events.sort(Comparator.<long[]>comparingLong(e -> e[0]).thenComparingLong(e -> e[1]));
    int running = 0;
    int peak = 0;
    for (long[] event : events) {
      running += (int) event[1];
      peak = Math.max(peak, running);
    }
    return peak;
  }

  private static JsonNode readTree(String json) {
    try {
      return MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new BenchmarkException("Invalid Spark stages JSON: " + e.getOriginalMessage());
    }
  }
}

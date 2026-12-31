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

package io.olake.fusion.perf.benchmark;

import io.olake.fusion.perf.core.PerfException;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * One benchmark run's results directory: {@code query-<ARM>.csv}, {@code commits-<ARM>.csv} and
 * {@code result.json}. {@code benchmark.sh} creates it and writes {@code logs/}.
 */
final class Results {
  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
  private static final String QUERY_HEADER = "time,runtime,compaction_time,status";

  private final Path dir;
  private int failedQueries;

  Results(Path dir) {
    this.dir = dir;
  }

  /** Q1 started at {@code time} took {@code runtimeMs}; adds the arm's compaction time so far. */
  synchronized void query(Arm arm, Instant time, long runtimeMs) {
    append(
        file("query", arm),
        QUERY_HEADER,
        time + "," + runtimeMs + "," + compactionMs(arm, time) + ",SUCCESS");
  }

  /** Q1 started at {@code time} failed: a row without runtime, so the failure shows. */
  synchronized void queryFailed(Arm arm, Instant time) {
    failedQueries++;
    append(file("query", arm), QUERY_HEADER, time + ",," + compactionMs(arm, time) + ",FAILED");
  }

  synchronized int failedQueries() {
    return failedQueries;
  }

  synchronized void commit(Arm arm, CommitRow row) {
    append(file("commits", arm), CommitRow.HEADER, row.csv());
  }

  /** The configs of the run. */
  void result(Map<String, Object> result) {
    try {
      MAPPER.writeValue(dir.resolve("result.json").toFile(), result);
    } catch (IOException e) {
      throw new PerfException("Failed to write result.json: " + e.getMessage(), e);
    }
  }

  /** {@code value} as {@code name}, a JSON file of the run's directory. */
  void json(String name, Object value) {
    try {
      MAPPER.writeValue(dir.resolve(name).toFile(), value);
    } catch (IOException e) {
      throw new PerfException("Failed to write " + name + ": " + e.getMessage(), e);
    }
  }

  /** Sum of the arm's compaction runs that ended by {@code time}, in milliseconds. */
  private long compactionMs(Arm arm, Instant time) {
    Path file = file("commits", arm);
    if (!Files.exists(file)) {
      return 0;
    }
    long total = 0;
    for (String line : read(file)) {
      if (line.isEmpty() || line.equals(CommitRow.HEADER)) {
        continue;
      }
      // time,type,detail,start,...: only a compaction has a start
      String[] fields = line.split(",", -1);
      if (fields[3].isEmpty()) {
        continue;
      }
      Instant end = Instant.parse(fields[0]);
      Instant start = Instant.parse(fields[3]);
      if (!end.isAfter(time)) {
        total += end.toEpochMilli() - start.toEpochMilli();
      }
    }
    return total;
  }

  private Path file(String kind, Arm arm) {
    return dir.resolve(kind + "-" + arm.name().toUpperCase(Locale.ROOT) + ".csv");
  }

  private static void append(Path file, String header, String line) {
    try {
      if (!Files.exists(file)) {
        Files.writeString(file, header + "\n", StandardCharsets.UTF_8);
      }
      Files.writeString(file, line + "\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
    } catch (IOException e) {
      throw new PerfException("Failed to write " + file + ": " + e.getMessage(), e);
    }
  }

  private static List<String> read(Path file) {
    try {
      return Files.readAllLines(file, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new PerfException("Failed to read " + file + ": " + e.getMessage(), e);
    }
  }
}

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
import java.util.ArrayList;
import java.util.List;

/** compactions-fusion.csv rows from Fusion optimizing-processes JSON (R12). */
public final class FusionRunRows {
  private static final String ARM = "fusion";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private FusionRunRows() {}

  /** One row per finished Run, any status; usage values are left null. */
  public static List<CompactionRow> fromProcesses(String processesJson) {
    List<CompactionRow> rows = new ArrayList<>();
    for (FusionRun run : runs(processesJson)) {
      rows.add(run.row());
    }
    return rows;
  }

  /** True when the JSON lists a Run that has not finished yet. */
  static boolean hasUnfinished(String processesJson) {
    for (JsonNode run : parse(processesJson).path("result").path("list")) {
      if (run.path("finishTime").asLong() <= 0) {
        return true;
      }
    }
    return false;
  }

  /** Finished Runs with their ids, so their Spark jobs can be matched (R12). */
  static List<FusionRun> runs(String processesJson) {
    JsonNode root = parse(processesJson);
    List<FusionRun> runs = new ArrayList<>();
    for (JsonNode run : root.path("result").path("list")) {
      long finish = run.path("finishTime").asLong();
      if (finish <= 0) {
        // still running: recorded once it has finished
        continue;
      }
      CompactionRow row =
          new CompactionRow(
              ARM,
              Instant.ofEpochMilli(run.path("startTime").asLong()),
              Instant.ofEpochMilli(finish),
              run.path("status").asText(),
              null,
              null,
              null);
      runs.add(new FusionRun(run.path("processId").asLong(), row));
    }
    return runs;
  }

  private static JsonNode parse(String processesJson) {
    try {
      return MAPPER.readTree(processesJson);
    } catch (JsonProcessingException e) {
      throw new BenchmarkException(
          "Invalid Fusion optimizing-processes JSON: " + e.getOriginalMessage());
    }
  }

  /** A finished Fusion Run: its id and its row. */
  static final class FusionRun {
    private final long runId;
    private final CompactionRow row;

    FusionRun(long runId, CompactionRow row) {
      this.runId = runId;
      this.row = row;
    }

    long runId() {
      return runId;
    }

    CompactionRow row() {
      return row;
    }
  }
}

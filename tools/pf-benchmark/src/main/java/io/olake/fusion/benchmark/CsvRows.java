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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** CSV lines of the result files (D-7). Times are ISO-8601 UTC, durations and runtimes in ms. */
final class CsvRows {
  static final String QUERY_HEADER = "arm,time,runtime,compaction_time,warm,error";
  static final String COMPACTION_HEADER =
      "arm,start_time,end_time,status,executors_used,memory_used,cores_used";

  private CsvRows() {}

  static String query(QueryRow row) {
    return String.join(
        ",",
        row.arm(),
        row.time().toString(),
        text(row.runtimeMs()),
        String.valueOf(row.compactionTime().toMillis()),
        String.valueOf(row.warm()),
        quote(row.error()));
  }

  static String compaction(CompactionRow row) {
    return String.join(
        ",",
        row.arm(),
        row.startTime().toString(),
        row.endTime().toString(),
        row.status(),
        text(row.executorsUsed()),
        text(row.memoryUsed()),
        text(row.coresUsed()));
  }

  /** Compaction rows of a file, without its header. */
  static List<CompactionRow> compactions(List<String> lines) {
    List<CompactionRow> rows = new ArrayList<>();
    for (String line : lines.subList(Math.min(1, lines.size()), lines.size())) {
      String[] f = line.split(",", -1);
      rows.add(
          new CompactionRow(
              f[0],
              Instant.parse(f[1]),
              Instant.parse(f[2]),
              f[3],
              f[4].isEmpty() ? null : Integer.valueOf(f[4]),
              f[5].isEmpty() ? null : Long.valueOf(f[5]),
              f[6].isEmpty() ? null : Integer.valueOf(f[6])));
    }
    return rows;
  }

  private static String text(Object value) {
    return value == null ? "" : value.toString();
  }

  /** Errors may hold commas, quotes or line breaks. */
  private static String quote(String value) {
    if (value == null) {
      return "";
    }
    return "\"" + value.replace("\"", "\"\"").replace('\n', ' ').replace('\r', ' ') + "\"";
  }
}

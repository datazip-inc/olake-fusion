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

import java.time.Instant;

/**
 * One commit on an arm's table: an ingestion (one CDC set) or a compaction run (Fusion's Lite,
 * Medium or Full, or Spark's rewrite_data_files). A compaction carries when it started, the
 * executors that ran during it, the peak memory working set of its driver and executors together,
 * the cores those executors requested, and their requested core-seconds during the run; an
 * ingestion leaves them empty, as is a resource that could not be read.
 */
final class CommitRow {
  static final String HEADER = "time,type,detail,start,executors,memory_bytes,cores,core_seconds";
  static final String INGESTION = "ingestion";

  /** When the commit happened: the ingestion's snapshot, or the end of the compaction run. */
  final Instant time;

  final String type;
  /** Free text without commas: the set and rows updated, or the run's status. */
  final String detail;

  final Instant start;
  final Integer executors;
  final Long memoryBytes;
  final Double cores;
  /** Each executor's requested cores times how long it ran during the run. */
  final Double coreSeconds;

  private CommitRow(
      Instant time,
      String type,
      String detail,
      Instant start,
      Integer executors,
      Long memoryBytes,
      Double cores,
      Double coreSeconds) {
    this.time = time;
    this.type = type;
    this.detail = detail;
    this.start = start;
    this.executors = executors;
    this.memoryBytes = memoryBytes;
    this.cores = cores;
    this.coreSeconds = coreSeconds;
  }

  static CommitRow ingestion(Instant time, int set, int rowsUpdated) {
    return new CommitRow(
        time,
        INGESTION,
        "set " + set + "; " + rowsUpdated + " rows updated",
        null,
        null,
        null,
        null,
        null);
  }

  static CommitRow compaction(
      String type,
      String detail,
      Instant start,
      Instant end,
      Integer executors,
      Long memoryBytes,
      Double cores,
      Double coreSeconds) {
    return new CommitRow(end, type, detail, start, executors, memoryBytes, cores, coreSeconds);
  }

  String csv() {
    return String.join(
        ",",
        time.toString(),
        type,
        detail,
        text(start),
        text(executors),
        text(memoryBytes),
        text(cores),
        text(coreSeconds));
  }

  private static String text(Object value) {
    return value == null ? "" : value.toString();
  }
}

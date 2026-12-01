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

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

class TestCompactionTime {

  @Test
  void sumsRunsEndedBeforeQueryTime() {
    List<CompactionRow> rows =
        List.of(
            row("2026-11-30T10:00:00Z", "2026-11-30T10:05:00Z", "SUCCESS"),
            row("2026-11-30T10:10:00Z", "2026-11-30T10:12:00Z", "FAILED"),
            row("2026-11-30T10:20:00Z", "2026-11-30T10:21:00Z", "CLOSED"),
            row("2026-11-30T10:29:00Z", "2026-11-30T10:35:00Z", "SUCCESS"));

    Duration total = CompactionTime.sumBefore(rows, Instant.parse("2026-11-30T10:30:00Z"));

    assertEquals(Duration.ofMinutes(8), total);
  }

  private static CompactionRow row(String start, String end, String status) {
    return new CompactionRow(
        "fusion", Instant.parse(start), Instant.parse(end), status, null, null, null);
  }
}

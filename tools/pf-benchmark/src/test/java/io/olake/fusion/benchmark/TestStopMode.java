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
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class TestStopMode {
  private static final Instant NOW = Instant.parse("2026-12-01T21:03:00Z");
  private static final String RUNNING =
      "{\"code\":200,\"result\":{\"list\":[{\"processId\":\"7\",\"status\":\"RUNNING\","
          + "\"startTime\":1796158800000,\"finishTime\":0}],\"total\":1}}";
  private static final String CLOSED =
      "{\"code\":200,\"result\":{\"list\":[{\"processId\":\"7\",\"status\":\"CLOSED\","
          + "\"startTime\":1796158800000,\"finishTime\":1796158860000}],\"total\":1}}";

  @Test
  void pendingCompactionPodGetsNoFailedRow() {
    assertEquals(
        Optional.empty(), StopMode.failedCompactionRow("compaction-spark-1,compaction,", NOW));
  }

  @Test
  void startedCompactionPodGetsFailedRow() {
    CompactionRow row =
        StopMode.failedCompactionRow("compaction-spark-1,compaction,2026-12-01T21:02:00Z", NOW)
            .orElseThrow();
    assertEquals("FAILED", row.status());
    assertEquals(Instant.parse("2026-12-01T21:02:00Z"), row.startTime());
  }

  @Test
  void waitsForTheClosedRunThenPollsOnce() throws InterruptedException {
    List<String> answers = new ArrayList<>(List.of(RUNNING, RUNNING, CLOSED));
    AtomicInteger polls = new AtomicInteger();
    List<Long> sleeps = new ArrayList<>();

    StopMode.finishFusionRuns(
        () -> answers.size() > 1 ? answers.remove(0) : answers.get(0),
        () -> {
          assertTrue(answers.size() == 1, "polled before the Run finished");
          polls.incrementAndGet();
        },
        Duration.ofMinutes(2),
        sleeps::add);

    assertEquals(1, polls.get());
    assertEquals(2, sleeps.size());
  }

  @Test
  void pollsAnywayAfterTheTimeout() throws InterruptedException {
    AtomicInteger polls = new AtomicInteger();
    List<Long> sleeps = new ArrayList<>();

    StopMode.finishFusionRuns(
        () -> RUNNING, polls::incrementAndGet, Duration.ofSeconds(30), sleeps::add);

    assertEquals(1, polls.get());
    assertEquals(30_000L, sleeps.stream().mapToLong(Long::longValue).sum());
  }
}

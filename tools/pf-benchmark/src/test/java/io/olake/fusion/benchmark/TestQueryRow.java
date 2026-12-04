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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

class TestQueryRow {
  private static final Instant TIME = Instant.parse("2026-11-30T10:00:00Z");

  @Test
  void firstQueryAfterStartIsNotWarm() {
    QueryRecorder recorder = new QueryRecorder("spark");

    QueryRow first = recorder.record(TIME, Duration.ZERO, () -> null);
    QueryRow second = recorder.record(TIME.plusSeconds(180), Duration.ZERO, () -> null);

    assertFalse(first.warm());
    assertTrue(second.warm());
    assertNotNull(first.runtimeMs());
    assertNull(first.error());
  }

  @Test
  void failedQueryHasEmptyRuntimeAndError() {
    QueryRecorder recorder = new QueryRecorder("fusion");

    QueryRow row =
        recorder.record(
            TIME,
            Duration.ofMinutes(3),
            () -> {
              throw new IllegalStateException("catalog unavailable");
            });

    assertEquals("fusion", row.arm());
    assertEquals(TIME, row.time());
    assertEquals(Duration.ofMinutes(3), row.compactionTime());
    assertNull(row.runtimeMs());
    assertTrue(row.error().contains("catalog unavailable"), row.error());
  }
}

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

import static io.olake.fusion.benchmark.BenchmarkFixtures.resource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

class TestFusionRunRows {

  @Test
  void recordsEveryStatus() {
    List<CompactionRow> rows = FusionRunRows.fromProcesses(resource("fusion-processes.json"));

    assertEquals(
        List.of("SUCCESS", "FAILED", "CLOSED", "CANCELED", "KILLED"),
        rows.stream().map(CompactionRow::status).collect(Collectors.toList()));
    CompactionRow first = rows.get(0);
    assertEquals("fusion", first.arm());
    assertEquals(Instant.ofEpochMilli(1796032800000L), first.startTime());
    assertEquals(Instant.ofEpochMilli(1796033100000L), first.endTime());
    assertNull(first.executorsUsed());
    assertNull(first.memoryUsed());
    assertNull(first.coresUsed());
  }
}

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
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class TestIngestionGuard {

  @Test
  void loadsS0BeforeRunStarts() {
    assertEquals(IngestionGuard.Decision.LOAD_S0, IngestionGuard.decide(false, false));
    assertEquals(IngestionGuard.Decision.PROCEED, IngestionGuard.decide(true, true));
  }

  @Test
  void failsWhenTableMissingMidRun() {
    BenchmarkException e =
        assertThrows(BenchmarkException.class, () -> IngestionGuard.decide(false, true));

    assertEquals("table missing mid-run; start a new run", e.getMessage());
  }
}

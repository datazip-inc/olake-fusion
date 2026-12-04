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

import java.util.OptionalLong;

class TestFusionJobMatcher {

  @Test
  void readsRunIdFromJobDescription() {
    assertEquals(
        OptionalLong.of(123L),
        FusionJobMatcher.runId(
            "Amoro rewrite files task, table name:fusion.tpch.lineitem,"
                + " task id:OptimizingTaskId(processId:123, taskId:4)"));
    assertEquals(OptionalLong.empty(), FusionJobMatcher.runId("collect at Q1.java:42"));
  }
}

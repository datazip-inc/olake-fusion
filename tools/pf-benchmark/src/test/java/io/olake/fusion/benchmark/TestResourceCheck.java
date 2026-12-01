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

import static io.olake.fusion.benchmark.ResourceFixtures.helmDefaults;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class TestResourceCheck {

  @Test
  void sameResourcesPass() {
    assertEquals(List.of(), ResourceCheck.differences(helmDefaults(), helmDefaults()));
  }

  @Test
  void reportsEachDifferentKeyWithBothValues() {
    Map<String, String> sparkArm = helmDefaults();
    sparkArm.put("spark.executor.memory", "2g");
    sparkArm.put("pod.memory.request", "4Gi");

    List<String> differences = ResourceCheck.differences(helmDefaults(), sparkArm);

    assertEquals(2, differences.size(), differences.toString());
    assertTrue(
        differences.contains("spark.executor.memory: fusion=4g, spark=2g"), differences.toString());
    assertTrue(
        differences.contains("pod.memory.request: fusion=2Gi, spark=4Gi"), differences.toString());
  }

  @Test
  void keySetOnOneSideIsADifference() {
    Map<String, String> fusion = helmDefaults();
    fusion.put("spark.dynamicAllocation.maxExecutors", "1");

    assertEquals(
        List.of("spark.dynamicAllocation.maxExecutors: fusion=1, spark=unset"),
        ResourceCheck.differences(fusion, helmDefaults()));
  }

  @Test
  void ignoresNonResourceKeys() {
    Map<String, String> fusion = helmDefaults();
    fusion.put("spark.kubernetes.container.image", "olakego/fusion-spark:latest");
    fusion.put("spark.kubernetes.namespace", "olake");
    Map<String, String> sparkArm = helmDefaults();
    sparkArm.put("spark.kubernetes.container.image", "olakego/fusion-pf-benchmark:local");
    sparkArm.put("spark.kubernetes.namespace", "pf-benchmark");

    assertEquals(List.of(), ResourceCheck.differences(fusion, sparkArm));
  }
}

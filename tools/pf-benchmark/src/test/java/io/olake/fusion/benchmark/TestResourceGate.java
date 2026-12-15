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
import static io.olake.fusion.benchmark.ResourceFixtures.helmDefaults;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.Map;

class TestResourceGate {

  @Test
  void failsWhenOptimizerMissing() {
    OptimizerObjects missing =
        new OptimizerObjects(
            "olake",
            "olake-fusion-optimizer",
            null,
            "olake-fusion-optimizer-config",
            resource("helm-optimizer-configmap.json"));

    BenchmarkException e =
        assertThrows(BenchmarkException.class, () -> ResourceGate.require(missing, helmDefaults()));

    assertTrue(e.getMessage().contains("olake-fusion-optimizer"), e.getMessage());
    assertTrue(e.getMessage().contains("namespace olake"), e.getMessage());
  }

  @Test
  void mismatchFailsListingEveryKey() {
    OptimizerObjects optimizer =
        new OptimizerObjects(
            "olake",
            "olake-fusion-optimizer",
            resource("helm-optimizer-deployment.json"),
            "olake-fusion-optimizer-config",
            resource("helm-optimizer-configmap.json"));
    Map<String, String> sparkArm = helmDefaults();
    sparkArm.put("spark.executor.memory", "2g");
    sparkArm.put("spark.executor.cores", "2");

    BenchmarkException e =
        assertThrows(BenchmarkException.class, () -> ResourceGate.require(optimizer, sparkArm));

    assertTrue(
        e.getMessage().contains("spark.executor.memory: fusion=4g, spark=2g"), e.getMessage());
    assertTrue(e.getMessage().contains("spark.executor.cores: fusion=1, spark=2"), e.getMessage());
  }
}

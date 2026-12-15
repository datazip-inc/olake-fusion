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

import org.junit.jupiter.api.Test;

import java.util.Map;

class TestSparkArmResources {

  @Test
  void readsCompactionSparkConfAndPodResources() {
    Map<String, String> compactionSparkConf =
        Map.of(
            "master", "k8s://https://kubernetes.default.svc:443",
            "driver.memory", "1g",
            "executor.memory", "4g",
            "executor.cores", "1",
            "dynamicAllocation.enabled", "true",
            "dynamicAllocation.shuffleTracking.enabled", "true",
            "kubernetes.container.image", "olakego/fusion-pf-benchmark:local");
    Map<String, String> podResources =
        Map.of("pod.cpu.request", "500m", "pod.memory.request", "2Gi");

    assertEquals(helmDefaults(), SparkArmResources.read(compactionSparkConf, podResources));
  }
}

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
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.stream.Collectors;

class TestOptimizerResources {

  @Test
  void readsHelmOptimizerResources() {
    Map<String, String> resources =
        OptimizerResources.read(
            resource("helm-optimizer-configmap.json"), resource("helm-optimizer-deployment.json"));

    assertEquals(helmDefaults(), onlyResourceKeys(resources));
  }

  @Test
  void deploymentConfOverridesSparkDefaults() {
    String deployment =
        resource("helm-optimizer-deployment.json")
            .replace(
                "\"--conf\", \"spark.driver.bindAddress=$(POD_IP)\",",
                "\"--conf\", \"spark.driver.bindAddress=$(POD_IP)\","
                    + " \"--conf\", \"spark.executor.memory=8g\",");

    Map<String, String> resources =
        OptimizerResources.read(resource("helm-optimizer-configmap.json"), deployment);

    assertEquals("8g", resources.get("spark.executor.memory"));
  }

  private static Map<String, String> onlyResourceKeys(Map<String, String> resources) {
    return resources.entrySet().stream()
        .filter(
            e ->
                ResourceCheck.SPARK_KEYS.contains(e.getKey())
                    || ResourceCheck.POD_KEYS.contains(e.getKey()))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }
}

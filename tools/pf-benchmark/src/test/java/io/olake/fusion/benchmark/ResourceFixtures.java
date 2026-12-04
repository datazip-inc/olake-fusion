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

import java.util.HashMap;
import java.util.Map;

/** The Helm optimizer's default resources (OLake-Helm helm/olake, commit 779696c). */
final class ResourceFixtures {
  private ResourceFixtures() {}

  static Map<String, String> helmDefaults() {
    Map<String, String> resources = new HashMap<>();
    resources.put("spark.driver.memory", "1g");
    resources.put("spark.executor.memory", "4g");
    resources.put("spark.executor.cores", "1");
    resources.put("spark.dynamicAllocation.enabled", "true");
    resources.put("spark.dynamicAllocation.shuffleTracking.enabled", "true");
    resources.put("pod.cpu.request", "500m");
    resources.put("pod.memory.request", "2Gi");
    return resources;
  }
}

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

import java.util.List;
import java.util.Map;

/** Refuses to run unless both arms have the same compaction resources (R14, E20, E21). */
public final class ResourceGate {
  private ResourceGate() {}

  /**
   * @throws BenchmarkException naming a missing optimizer object and its namespace, or listing
   *     every differing key with both values
   */
  public static void require(OptimizerObjects optimizer, Map<String, String> sparkArm) {
    requirePresent(optimizer.deploymentJson(), "Deployment", optimizer.deploymentName(), optimizer);
    requirePresent(optimizer.configMapJson(), "ConfigMap", optimizer.configMapName(), optimizer);
    List<String> differences =
        ResourceCheck.differences(
            OptimizerResources.read(optimizer.configMapJson(), optimizer.deploymentJson()),
            sparkArm);
    if (!differences.isEmpty()) {
      throw new BenchmarkException(
          "The Spark arm's compaction resources differ from the Fusion optimizer's; not running:\n  "
              + String.join("\n  ", differences));
    }
  }

  private static void requirePresent(
      String json, String kind, String name, OptimizerObjects optimizer) {
    if (json == null) {
      throw new BenchmarkException(
          "Fusion optimizer "
              + kind
              + " "
              + name
              + " not found in namespace "
              + optimizer.namespace());
    }
  }
}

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

/** The Spark arm's compaction resources, under the same keys as the optimizer's (R14). */
public final class SparkArmResources {
  private SparkArmResources() {}

  /**
   * @param compactionSparkConf compaction.spark.* settings with the prefix removed, for example
   *     executor.memory
   * @param podResources the compaction pod's requests and limits, keyed pod.cpu.request and so on
   */
  public static Map<String, String> read(
      Map<String, String> compactionSparkConf, Map<String, String> podResources) {
    Map<String, String> resources = new HashMap<>();
    compactionSparkConf.forEach(
        (key, value) -> {
          if (ResourceCheck.SPARK_KEYS.contains("spark." + key)) {
            resources.put("spark." + key, value);
          }
        });
    podResources.forEach(
        (key, value) -> {
          if (ResourceCheck.POD_KEYS.contains(key)) {
            resources.put(key, value);
          }
        });
    return resources;
  }
}

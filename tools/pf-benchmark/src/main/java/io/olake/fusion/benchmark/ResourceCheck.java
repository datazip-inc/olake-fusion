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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Compares the two arms' compaction resources key by key (R14, D-14). */
public final class ResourceCheck {
  /** Spark settings that decide the resources of a compaction. */
  public static final List<String> SPARK_KEYS =
      List.of(
          "spark.driver.memory",
          "spark.driver.cores",
          "spark.executor.memory",
          "spark.executor.cores",
          "spark.executor.memoryOverhead",
          "spark.executor.instances",
          "spark.dynamicAllocation.enabled",
          "spark.dynamicAllocation.minExecutors",
          "spark.dynamicAllocation.maxExecutors",
          "spark.dynamicAllocation.initialExecutors",
          "spark.dynamicAllocation.shuffleTracking.enabled",
          "spark.kubernetes.executor.request.cores",
          "spark.kubernetes.executor.limit.cores");

  /** The driver container's requests and limits. */
  public static final List<String> POD_KEYS =
      List.of("pod.cpu.request", "pod.cpu.limit", "pod.memory.request", "pod.memory.limit");

  private ResourceCheck() {}

  /**
   * One line per resource key whose values differ, "key: fusion=..., spark=..."; a key set on one
   * side only is a difference ("unset" on the other).
   */
  public static List<String> differences(Map<String, String> fusion, Map<String, String> sparkArm) {
    List<String> differences = new ArrayList<>();
    for (List<String> keys : List.of(SPARK_KEYS, POD_KEYS)) {
      for (String key : keys) {
        String fusionValue = fusion.get(key);
        String sparkValue = sparkArm.get(key);
        if (!Objects.equals(fusionValue, sparkValue)) {
          differences.add(
              key + ": fusion=" + orUnset(fusionValue) + ", spark=" + orUnset(sparkValue));
        }
      }
    }
    return differences;
  }

  private static String orUnset(String value) {
    return value == null ? "unset" : value;
  }
}

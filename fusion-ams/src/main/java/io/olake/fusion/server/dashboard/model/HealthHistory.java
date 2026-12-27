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

package io.olake.fusion.server.dashboard.model;

import java.util.List;
import java.util.Map;

/**
 * Health over time of one table (GET .../{table}/health-history).
 *
 * @param rules SCORE (the score's tier limits; lower is worse) and each check id -> its limits, for
 *     the zone lines
 * @param failedRuns failed compaction runs in the range; they commit nothing, so they have no point
 */
public record HealthHistory(Map<String, Limits> rules, int failedRuns, List<Point> points) {

  public record Limits(Double warningLimit, Double criticalLimit) {}

  /**
   * One checked snapshot.
   *
   * @param producer who wrote the snapshot: FUSION, OLAKE_GO or EXTERNAL
   * @param run the compaction run that committed this snapshot, or null
   */
  public record Point(
      long ts,
      String snapshotId,
      String operation,
      String producer,
      int score,
      Map<String, Double> checks,
      Run run) {}

  /**
   * The run that committed a point's snapshot, with table totals before and after it.
   *
   * @param before null when not known
   */
  public record Run(String processId, String type, Totals before, Totals after) {}

  public record Totals(long dataFiles, long smallFiles, long dataSize) {}
}

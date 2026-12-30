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

package io.olake.fusion.table.descriptor;

import java.util.List;

/**
 * The health section of a table, as the APIs return it. Score, snapshotId, checkedAt and table are
 * null when the table has not been checked yet.
 *
 * @param reason why the table has its status, in one sentence
 * @param suggestedRun the run that fixes the check adding the most query time among the problems;
 *     null when every check is OK
 */
public record TableHealthInfo(
    Integer score,
    String status,
    String reason,
    String suggestedRun,
    String snapshotId,
    Long checkedAt,
    List<Check> checks,
    Metrics table) {

  /**
   * One check of the table.
   *
   * @param addedLatency latency the check adds to a query vs a clean table, e.g. 0.25 = 25% slower
   */
  public record Check(
      String check,
      String status,
      double addedLatency,
      double value,
      Double warningLimit,
      Double criticalLimit,
      String reason) {}

  /**
   * The table's file metrics.
   *
   * @param smallFiles small files a run can merge, as the SMALL_FILES check counts them
   */
  public record Metrics(
      long dataSize,
      long dataFiles,
      long smallFiles,
      long equalityDeleteFiles,
      long positionDeleteFiles) {}
}

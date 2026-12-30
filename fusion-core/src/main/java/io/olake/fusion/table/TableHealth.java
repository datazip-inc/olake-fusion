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

package io.olake.fusion.table;

import java.util.ArrayList;
import java.util.List;

/**
 * A table's latest health result, stored in {@code table_runtime.table_summary} as the {@code
 * health} object; null until the table is first checked. Written once per check and never changed
 * afterwards, so it is shared between copies of the summary.
 *
 * @param formulaVersion the version of the check formulas that worked this out; 0 when stored
 *     before versions
 * @param score 0-100
 * @param status HEALTHY, WARNING or CRITICAL
 * @param counts counts of the table's live files at the checked snapshot
 * @param lastFullScanAt when every manifest was last read; between full scans a new snapshot is
 *     added on from its own added and removed files
 */
public record TableHealth(
    int formulaVersion,
    int score,
    String status,
    long snapshotId,
    long checkedAt,
    List<HealthCheckResult> checks,
    HealthCounts counts,
    long lastFullScanAt) {

  // health stored without checks or counts reads them as empty
  public TableHealth {
    checks = checks == null ? new ArrayList<>() : checks;
    counts = counts == null ? new HealthCounts() : counts;
  }

  /** A copy checked at another time; it shares the checks and counts, as neither changes. */
  public TableHealth withCheckedAt(long checkedAt) {
    return new TableHealth(
        formulaVersion, score, status, snapshotId, checkedAt, checks, counts, lastFullScanAt);
  }
}

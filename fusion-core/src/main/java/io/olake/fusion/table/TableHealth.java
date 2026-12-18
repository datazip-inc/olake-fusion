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
 */
public class TableHealth {
  // 0-100
  private int score;
  // HEALTHY, WARNING or CRITICAL
  private String status;
  private long snapshotId;
  private long checkedAt;
  private List<HealthCheckResult> checks = new ArrayList<>();

  // counts of the table's live files at the checked snapshot
  private HealthCounts counts = new HealthCounts();

  // when every manifest was last read; between full scans a new snapshot is added on from its
  // own added and removed files
  private long lastFullScanAt;

  /** A copy checked at another time; it shares the checks and counts, as neither changes. */
  public TableHealth withCheckedAt(long checkedAt) {
    TableHealth copy = new TableHealth();
    copy.score = score;
    copy.status = status;
    copy.snapshotId = snapshotId;
    copy.checkedAt = checkedAt;
    copy.checks = checks;
    copy.counts = counts;
    copy.lastFullScanAt = lastFullScanAt;
    return copy;
  }

  public int getScore() {
    return score;
  }

  public void setScore(int score) {
    this.score = score;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public long getSnapshotId() {
    return snapshotId;
  }

  public void setSnapshotId(long snapshotId) {
    this.snapshotId = snapshotId;
  }

  public long getCheckedAt() {
    return checkedAt;
  }

  public void setCheckedAt(long checkedAt) {
    this.checkedAt = checkedAt;
  }

  public List<HealthCheckResult> getChecks() {
    return checks;
  }

  public void setChecks(List<HealthCheckResult> checks) {
    this.checks = checks;
  }

  public long getLastFullScanAt() {
    return lastFullScanAt;
  }

  public void setLastFullScanAt(long lastFullScanAt) {
    this.lastFullScanAt = lastFullScanAt;
  }

  public HealthCounts getCounts() {
    return counts;
  }

  public void setCounts(HealthCounts counts) {
    this.counts = counts;
  }
}

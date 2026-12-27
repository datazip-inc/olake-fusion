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
 */
public class TableHealthInfo {
  private Integer score;
  private String status;
  // why the table has its status, in one sentence
  private String reason;
  // the run that fixes the check adding the most query time among the problems; null when every
  // check is OK
  private String suggestedRun;
  private String snapshotId;
  private Long checkedAt;
  private List<Check> checks;
  private Metrics table;

  public TableHealthInfo() {}

  public TableHealthInfo(
      Integer score,
      String status,
      String reason,
      String suggestedRun,
      String snapshotId,
      Long checkedAt,
      List<Check> checks,
      Metrics table) {
    this.score = score;
    this.status = status;
    this.reason = reason;
    this.suggestedRun = suggestedRun;
    this.snapshotId = snapshotId;
    this.checkedAt = checkedAt;
    this.checks = checks;
    this.table = table;
  }

  public Integer getScore() {
    return score;
  }

  public void setScore(Integer score) {
    this.score = score;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public String getReason() {
    return reason;
  }

  public void setReason(String reason) {
    this.reason = reason;
  }

  public String getSuggestedRun() {
    return suggestedRun;
  }

  public void setSuggestedRun(String suggestedRun) {
    this.suggestedRun = suggestedRun;
  }

  public String getSnapshotId() {
    return snapshotId;
  }

  public void setSnapshotId(String snapshotId) {
    this.snapshotId = snapshotId;
  }

  public Long getCheckedAt() {
    return checkedAt;
  }

  public void setCheckedAt(Long checkedAt) {
    this.checkedAt = checkedAt;
  }

  public List<Check> getChecks() {
    return checks;
  }

  public void setChecks(List<Check> checks) {
    this.checks = checks;
  }

  public Metrics getTable() {
    return table;
  }

  public void setTable(Metrics table) {
    this.table = table;
  }

  public static class Check {
    private String check;
    private String status;
    // latency the check adds to a query vs a clean table, e.g. 0.25 = 25% slower
    private double addedLatency;
    private double value;
    private Double warningLimit;
    private Double criticalLimit;
    private String reason;

    public Check() {}

    public Check(
        String check,
        String status,
        double addedLatency,
        double value,
        Double warningLimit,
        Double criticalLimit,
        String reason) {
      this.check = check;
      this.status = status;
      this.addedLatency = addedLatency;
      this.value = value;
      this.warningLimit = warningLimit;
      this.criticalLimit = criticalLimit;
      this.reason = reason;
    }

    public String getCheck() {
      return check;
    }

    public void setCheck(String check) {
      this.check = check;
    }

    public String getStatus() {
      return status;
    }

    public void setStatus(String status) {
      this.status = status;
    }

    public double getAddedLatency() {
      return addedLatency;
    }

    public void setAddedLatency(double addedLatency) {
      this.addedLatency = addedLatency;
    }

    public double getValue() {
      return value;
    }

    public void setValue(double value) {
      this.value = value;
    }

    public Double getWarningLimit() {
      return warningLimit;
    }

    public void setWarningLimit(Double warningLimit) {
      this.warningLimit = warningLimit;
    }

    public Double getCriticalLimit() {
      return criticalLimit;
    }

    public void setCriticalLimit(Double criticalLimit) {
      this.criticalLimit = criticalLimit;
    }

    public String getReason() {
      return reason;
    }

    public void setReason(String reason) {
      this.reason = reason;
    }
  }

  public static class Metrics {
    private long dataSize;
    private long dataFiles;
    // small files a run can merge, as the SMALL_FILES check counts them
    private long smallFiles;
    private long equalityDeleteFiles;
    private long positionDeleteFiles;

    public Metrics() {}

    public Metrics(
        long dataSize,
        long dataFiles,
        long smallFiles,
        long equalityDeleteFiles,
        long positionDeleteFiles) {
      this.dataSize = dataSize;
      this.dataFiles = dataFiles;
      this.smallFiles = smallFiles;
      this.equalityDeleteFiles = equalityDeleteFiles;
      this.positionDeleteFiles = positionDeleteFiles;
    }

    public long getDataSize() {
      return dataSize;
    }

    public void setDataSize(long dataSize) {
      this.dataSize = dataSize;
    }

    public long getDataFiles() {
      return dataFiles;
    }

    public void setDataFiles(long dataFiles) {
      this.dataFiles = dataFiles;
    }

    public long getSmallFiles() {
      return smallFiles;
    }

    public void setSmallFiles(long smallFiles) {
      this.smallFiles = smallFiles;
    }

    public long getEqualityDeleteFiles() {
      return equalityDeleteFiles;
    }

    public void setEqualityDeleteFiles(long equalityDeleteFiles) {
      this.equalityDeleteFiles = equalityDeleteFiles;
    }

    public long getPositionDeleteFiles() {
      return positionDeleteFiles;
    }

    public void setPositionDeleteFiles(long positionDeleteFiles) {
      this.positionDeleteFiles = positionDeleteFiles;
    }
  }
}

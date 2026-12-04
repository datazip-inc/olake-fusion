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

/** Health over time of one table (GET .../{table}/health-history). */
public class HealthHistory {
  // SCORE (the score's tier limits; lower is worse) and each check id -> its limits, for the zone
  // lines
  private Map<String, Limits> rules;
  // failed compaction runs in the range; they commit nothing, so they have no point
  private int failedRuns;
  private List<Point> points;

  public HealthHistory() {}

  public HealthHistory(Map<String, Limits> rules, int failedRuns, List<Point> points) {
    this.rules = rules;
    this.failedRuns = failedRuns;
    this.points = points;
  }

  public Map<String, Limits> getRules() {
    return rules;
  }

  public void setRules(Map<String, Limits> rules) {
    this.rules = rules;
  }

  public int getFailedRuns() {
    return failedRuns;
  }

  public void setFailedRuns(int failedRuns) {
    this.failedRuns = failedRuns;
  }

  public List<Point> getPoints() {
    return points;
  }

  public void setPoints(List<Point> points) {
    this.points = points;
  }

  public static class Limits {
    private Double warningLimit;
    private Double criticalLimit;

    public Limits() {}

    public Limits(Double warningLimit, Double criticalLimit) {
      this.warningLimit = warningLimit;
      this.criticalLimit = criticalLimit;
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
  }

  /** One checked snapshot. */
  public static class Point {
    private long ts;
    private String snapshotId;
    private String operation;
    private String producer;
    private int score;
    private Map<String, Double> checks;
    private long addedFiles;
    private long deletedFiles;
    private long records;
    // the compaction run that committed this snapshot, or null
    private Run run;

    public Point() {}

    public Point(
        long ts,
        String snapshotId,
        String operation,
        String producer,
        int score,
        Map<String, Double> checks,
        long addedFiles,
        long deletedFiles,
        long records,
        Run run) {
      this.ts = ts;
      this.snapshotId = snapshotId;
      this.operation = operation;
      this.producer = producer;
      this.score = score;
      this.checks = checks;
      this.addedFiles = addedFiles;
      this.deletedFiles = deletedFiles;
      this.records = records;
      this.run = run;
    }

    public long getTs() {
      return ts;
    }

    public void setTs(long ts) {
      this.ts = ts;
    }

    public String getSnapshotId() {
      return snapshotId;
    }

    public void setSnapshotId(String snapshotId) {
      this.snapshotId = snapshotId;
    }

    public String getOperation() {
      return operation;
    }

    public void setOperation(String operation) {
      this.operation = operation;
    }

    public String getProducer() {
      return producer;
    }

    public void setProducer(String producer) {
      this.producer = producer;
    }

    public int getScore() {
      return score;
    }

    public void setScore(int score) {
      this.score = score;
    }

    public Map<String, Double> getChecks() {
      return checks;
    }

    public void setChecks(Map<String, Double> checks) {
      this.checks = checks;
    }

    public long getAddedFiles() {
      return addedFiles;
    }

    public void setAddedFiles(long addedFiles) {
      this.addedFiles = addedFiles;
    }

    public long getDeletedFiles() {
      return deletedFiles;
    }

    public void setDeletedFiles(long deletedFiles) {
      this.deletedFiles = deletedFiles;
    }

    public long getRecords() {
      return records;
    }

    public void setRecords(long records) {
      this.records = records;
    }

    public Run getRun() {
      return run;
    }

    public void setRun(Run run) {
      this.run = run;
    }
  }

  /** The run that committed a point's snapshot, with table totals before and after it. */
  public static class Run {
    private String processId;
    private String type;
    // null when not known
    private Totals before;
    private Totals after;

    public Run() {}

    public Run(String processId, String type, Totals before, Totals after) {
      this.processId = processId;
      this.type = type;
      this.before = before;
      this.after = after;
    }

    public String getProcessId() {
      return processId;
    }

    public void setProcessId(String processId) {
      this.processId = processId;
    }

    public String getType() {
      return type;
    }

    public void setType(String type) {
      this.type = type;
    }

    public Totals getBefore() {
      return before;
    }

    public void setBefore(Totals before) {
      this.before = before;
    }

    public Totals getAfter() {
      return after;
    }

    public void setAfter(Totals after) {
      this.after = after;
    }
  }

  public static class Totals {
    private long dataFiles;
    private long smallFiles;
    private long dataSize;

    public Totals() {}

    public Totals(long dataFiles, long smallFiles, long dataSize) {
      this.dataFiles = dataFiles;
      this.smallFiles = smallFiles;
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

    public long getDataSize() {
      return dataSize;
    }

    public void setDataSize(long dataSize) {
      this.dataSize = dataSize;
    }
  }
}

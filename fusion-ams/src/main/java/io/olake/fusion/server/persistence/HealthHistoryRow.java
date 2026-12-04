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

package io.olake.fusion.server.persistence;

/** One row of {@code table_health_history}: a checked snapshot and its health. */
public class HealthHistoryRow {
  private long tableId;
  private long snapshotId;
  private long commitTime;
  private long checkedAt;
  private String operation;
  private String producer;
  private long addedFiles;
  private long deletedFiles;
  private long records;
  private int score;
  // JSON object: check id -> value
  private String checks;

  public long getTableId() {
    return tableId;
  }

  public void setTableId(long tableId) {
    this.tableId = tableId;
  }

  public long getSnapshotId() {
    return snapshotId;
  }

  public void setSnapshotId(long snapshotId) {
    this.snapshotId = snapshotId;
  }

  public long getCommitTime() {
    return commitTime;
  }

  public void setCommitTime(long commitTime) {
    this.commitTime = commitTime;
  }

  public long getCheckedAt() {
    return checkedAt;
  }

  public void setCheckedAt(long checkedAt) {
    this.checkedAt = checkedAt;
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

  public int getScore() {
    return score;
  }

  public void setScore(int score) {
    this.score = score;
  }

  public String getChecks() {
    return checks;
  }

  public void setChecks(String checks) {
    this.checks = checks;
  }
}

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

/**
 * A table's health and totals at one point of a run: before it was planned, or after it. Stored as
 * JSON in the run summary; Jackson fills the fields through the getters' properties.
 */
public class RunHealthInfo {
  private Integer score;
  private String snapshotId;
  private long dataFiles;
  // small files a run can merge, as the SMALL_FILES check counts them
  private long smallFiles;
  private long dataSize;
  private long equalityDeleteFiles;
  private long positionDeleteFiles;
  private long records;

  public RunHealthInfo() {}

  public RunHealthInfo(
      Integer score,
      String snapshotId,
      long dataFiles,
      long smallFiles,
      long dataSize,
      long equalityDeleteFiles,
      long positionDeleteFiles,
      long records) {
    this.score = score;
    this.snapshotId = snapshotId;
    this.dataFiles = dataFiles;
    this.smallFiles = smallFiles;
    this.dataSize = dataSize;
    this.equalityDeleteFiles = equalityDeleteFiles;
    this.positionDeleteFiles = positionDeleteFiles;
    this.records = records;
  }

  public Integer getScore() {
    return score;
  }

  public void setScore(Integer score) {
    this.score = score;
  }

  public String getSnapshotId() {
    return snapshotId;
  }

  public void setSnapshotId(String snapshotId) {
    this.snapshotId = snapshotId;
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

  public long getRecords() {
    return records;
  }

  public void setRecords(long records) {
    this.records = records;
  }
}

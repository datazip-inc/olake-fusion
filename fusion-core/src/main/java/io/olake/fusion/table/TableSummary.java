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

public class TableSummary {
  private long totalFileSize = 0L;
  private int totalFileCount = 0;
  private long pendingFileSize = 0L;
  private int pendingFileCount = 0;
  // the latest health result, null until the table is checked
  private TableHealth health;

  public TableSummary copy() {
    TableSummary summary = new TableSummary();
    summary.setTotalFileSize(this.totalFileSize);
    summary.setTotalFileCount(this.totalFileCount);
    summary.setPendingFileSize(this.pendingFileSize);
    summary.setPendingFileCount(this.pendingFileCount);
    summary.setHealth(this.health);
    return summary;
  }

  public long getTotalFileSize() {
    return totalFileSize;
  }

  public void setTotalFileSize(long totalFileSize) {
    this.totalFileSize = totalFileSize;
  }

  public int getTotalFileCount() {
    return totalFileCount;
  }

  public void setTotalFileCount(int totalFileCount) {
    this.totalFileCount = totalFileCount;
  }

  public long getPendingFileSize() {
    return pendingFileSize;
  }

  public void setPendingFileSize(long pendingFileSize) {
    this.pendingFileSize = pendingFileSize;
  }

  public int getPendingFileCount() {
    return pendingFileCount;
  }

  public void setPendingFileCount(int pendingFileCount) {
    this.pendingFileCount = pendingFileCount;
  }

  public TableHealth getHealth() {
    return health;
  }

  public void setHealth(TableHealth health) {
    this.health = health;
  }
}

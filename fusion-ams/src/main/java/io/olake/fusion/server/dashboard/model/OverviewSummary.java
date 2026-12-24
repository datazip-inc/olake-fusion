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

import org.apache.amoro.shade.guava32.com.google.common.base.MoreObjects;

public class OverviewSummary {

  private int catalogCnt;
  private int tableCnt;
  private long tableTotalSize;
  private int totalCpu;
  private long totalMemory;
  private Health health;

  public OverviewSummary() {}

  public OverviewSummary(
      int catalogCnt, int tableCnt, long tableTotalSize, int totalCpu, long totalMemory) {
    this.catalogCnt = catalogCnt;
    this.tableCnt = tableCnt;
    this.tableTotalSize = tableTotalSize;
    this.totalCpu = totalCpu;
    this.totalMemory = totalMemory;
  }

  public int getCatalogCnt() {
    return catalogCnt;
  }

  public void setCatalogCnt(int catalogCnt) {
    this.catalogCnt = catalogCnt;
  }

  public int getTableCnt() {
    return tableCnt;
  }

  public void setTableCnt(int tableCnt) {
    this.tableCnt = tableCnt;
  }

  public long getTableTotalSize() {
    return tableTotalSize;
  }

  public void setTableTotalSize(long tableTotalSize) {
    this.tableTotalSize = tableTotalSize;
  }

  public int getTotalCpu() {
    return totalCpu;
  }

  public void setTotalCpu(int totalCpu) {
    this.totalCpu = totalCpu;
  }

  public long getTotalMemory() {
    return totalMemory;
  }

  public void setTotalMemory(long totalMemory) {
    this.totalMemory = totalMemory;
  }

  public Health getHealth() {
    return health;
  }

  public void setHealth(Health health) {
    this.health = health;
  }

  /** Tables per health tier, tables with optimizing off, and the oldest check among them. */
  public static class Health {
    private long healthy;
    private long warning;
    private long critical;
    // tables with no health yet; not in tableCnt
    private long notDetermined;
    private long optimizingOff;
    // null when no counted table has been checked yet
    private Long checkedAt;

    public Health() {}

    public Health(
        long healthy,
        long warning,
        long critical,
        long notDetermined,
        long optimizingOff,
        Long checkedAt) {
      this.healthy = healthy;
      this.warning = warning;
      this.critical = critical;
      this.notDetermined = notDetermined;
      this.optimizingOff = optimizingOff;
      this.checkedAt = checkedAt;
    }

    public long getHealthy() {
      return healthy;
    }

    public void setHealthy(long healthy) {
      this.healthy = healthy;
    }

    public long getWarning() {
      return warning;
    }

    public void setWarning(long warning) {
      this.warning = warning;
    }

    public long getCritical() {
      return critical;
    }

    public void setCritical(long critical) {
      this.critical = critical;
    }

    public long getNotDetermined() {
      return notDetermined;
    }

    public void setNotDetermined(long notDetermined) {
      this.notDetermined = notDetermined;
    }

    public long getOptimizingOff() {
      return optimizingOff;
    }

    public void setOptimizingOff(long optimizingOff) {
      this.optimizingOff = optimizingOff;
    }

    public Long getCheckedAt() {
      return checkedAt;
    }

    public void setCheckedAt(Long checkedAt) {
      this.checkedAt = checkedAt;
    }
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("catalogCnt", catalogCnt)
        .add("tableCnt", tableCnt)
        .add("tableTotalSize", tableTotalSize)
        .add("totalCpu", totalCpu)
        .add("totalMemory", totalMemory)
        .toString();
  }
}

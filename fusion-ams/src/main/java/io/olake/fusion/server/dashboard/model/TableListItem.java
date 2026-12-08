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

import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.server.health.HealthStatus;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.table.TableSummary;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** One row of the tables list (GET /api/ams/v1/tables). */
public class TableListItem {
  private String catalog;
  private String db;
  private String table;
  // null when the table has not been checked yet
  private Integer healthScore;
  private String healthStatus;
  private long dataSize;
  private boolean olakeCreated;
  private boolean optimizingEnabled;
  // snapshot expiry on: snapshot-expire.enabled, or a snapshot-expire.trigger.cron when not set
  private boolean cleanupEnabled;
  // job (minor, major, full, expiry) -> its latest run, or null
  private Map<String, LastRun> lastRuns;
  // only with include=problems: the checks at Warning or Critical, worst first
  @JsonInclude(JsonInclude.Include.NON_NULL)
  private List<Problem> problems;

  public TableListItem() {}

  /** The row of one table, from its runtime and stored summary. */
  public TableListItem(
      DefaultTableRuntime runtime, Map<String, LastRun> lastRuns, List<Problem> problems) {
    ServerTableIdentifier id = runtime.getTableIdentifier();
    TableSummary summary = runtime.store().getTableSummary();
    this.catalog = id.getCatalog();
    this.db = id.getDatabase();
    this.table = id.getTableName();
    this.healthScore = summary.getHealth() == null ? null : summary.getHealth().getScore();
    this.healthStatus = healthStatus(summary);
    this.dataSize = runtime.getDataSize();
    this.olakeCreated = runtime.isOlakeCreated();
    this.optimizingEnabled = runtime.getOptimizingConfig().isEnabled();
    this.cleanupEnabled = runtime.getTableConfiguration().isExpireSnapshotEnabled();
    this.lastRuns = lastRuns;
    this.problems = problems;
  }

  /** The table's stored health status; NOT_DETERMINED until it is first checked. */
  public static String healthStatus(TableSummary summary) {
    return HealthStatus.of(summary.getHealth());
  }

  /** Last runs of a table with none yet: every job null. */
  public static Map<String, LastRun> noRuns() {
    Map<String, LastRun> runs = new LinkedHashMap<>();
    for (String job : new String[] {"minor", "major", "full", "expiry"}) {
      runs.put(job, null);
    }
    return runs;
  }

  public String getCatalog() {
    return catalog;
  }

  public void setCatalog(String catalog) {
    this.catalog = catalog;
  }

  public String getDb() {
    return db;
  }

  public void setDb(String db) {
    this.db = db;
  }

  public String getTable() {
    return table;
  }

  public void setTable(String table) {
    this.table = table;
  }

  public Integer getHealthScore() {
    return healthScore;
  }

  public void setHealthScore(Integer healthScore) {
    this.healthScore = healthScore;
  }

  public String getHealthStatus() {
    return healthStatus;
  }

  public void setHealthStatus(String healthStatus) {
    this.healthStatus = healthStatus;
  }

  public long getDataSize() {
    return dataSize;
  }

  public void setDataSize(long dataSize) {
    this.dataSize = dataSize;
  }

  public boolean isOlakeCreated() {
    return olakeCreated;
  }

  public void setOlakeCreated(boolean olakeCreated) {
    this.olakeCreated = olakeCreated;
  }

  public boolean isOptimizingEnabled() {
    return optimizingEnabled;
  }

  public void setOptimizingEnabled(boolean optimizingEnabled) {
    this.optimizingEnabled = optimizingEnabled;
  }

  public boolean isCleanupEnabled() {
    return cleanupEnabled;
  }

  public void setCleanupEnabled(boolean cleanupEnabled) {
    this.cleanupEnabled = cleanupEnabled;
  }

  public Map<String, LastRun> getLastRuns() {
    return lastRuns;
  }

  public void setLastRuns(Map<String, LastRun> lastRuns) {
    this.lastRuns = lastRuns;
  }

  @JsonInclude(JsonInclude.Include.NON_NULL)
  public List<Problem> getProblems() {
    return problems;
  }

  public void setProblems(List<Problem> problems) {
    this.problems = problems;
  }

  /** A check at Warning or Critical, for the Overview's problem tags and their colour. */
  public static class Problem {
    private String check;
    private String status;

    public Problem() {}

    public Problem(String check, String status) {
      this.check = check;
      this.status = status;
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
  }

  /** The latest run of one job, whatever its status. */
  public static class LastRun {
    private String status;
    // null while the run is going
    private Long finishTime;
    private String processId;

    public LastRun() {}

    public LastRun(String status, Long finishTime, String processId) {
      this.status = status;
      this.finishTime = finishTime;
      this.processId = processId;
    }

    public String getStatus() {
      return status;
    }

    public void setStatus(String status) {
      this.status = status;
    }

    public Long getFinishTime() {
      return finishTime;
    }

    public void setFinishTime(Long finishTime) {
      this.finishTime = finishTime;
    }

    public String getProcessId() {
      return processId;
    }

    public void setProcessId(String processId) {
      this.processId = processId;
    }
  }
}

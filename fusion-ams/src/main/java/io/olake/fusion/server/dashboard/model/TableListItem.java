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

/**
 * One row of the tables list (GET /api/ams/v1/tables).
 *
 * @param healthScore null when the table has not been checked yet
 * @param cleanupEnabled snapshot expiry on: snapshot-expire.enabled, or a
 *     snapshot-expire.trigger.cron when not set
 * @param lastRuns job (minor, major, full, expiry) -> its latest run, or null
 * @param problems only with include=problems: the checks at Warning or Critical, worst first
 */
public record TableListItem(
    String catalog,
    String db,
    String table,
    Integer healthScore,
    String healthStatus,
    long dataSize,
    boolean olakeCreated,
    boolean optimizingEnabled,
    boolean cleanupEnabled,
    Map<String, LastRun> lastRuns,
    @JsonInclude(JsonInclude.Include.NON_NULL) List<Problem> problems) {

  /** The row of one table, from its runtime and stored summary. */
  public static TableListItem of(
      DefaultTableRuntime runtime, Map<String, LastRun> lastRuns, List<Problem> problems) {
    ServerTableIdentifier id = runtime.getTableIdentifier();
    TableSummary summary = runtime.store().getTableSummary();
    return new TableListItem(
        id.getCatalog(),
        id.getDatabase(),
        id.getTableName(),
        summary.getHealth() == null ? null : summary.getHealth().score(),
        healthStatus(summary),
        runtime.getDataSize(),
        runtime.isOlakeCreated(),
        runtime.getOptimizingConfig().isEnabled(),
        runtime.getTableConfiguration().isExpireSnapshotEnabled(),
        lastRuns,
        problems);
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

  /** A check at Warning or Critical, for the Overview's problem tags and their colour. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record Problem(String check, String status) {}

  /**
   * The latest run of one job, whatever its status.
   *
   * @param finishTime null while the run is going
   */
  public record LastRun(String status, Long finishTime, String processId) {}
}

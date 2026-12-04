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

package io.olake.fusion.server.scheduler.inline;

import io.olake.fusion.FusionTable;
import io.olake.fusion.TableFormat;
import io.olake.fusion.TableRuntime;
import io.olake.fusion.server.health.TableHealthCalculator;
import io.olake.fusion.server.scheduler.PeriodicTableScheduler;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.server.table.TableService;
import io.olake.fusion.server.utils.Command;
import io.olake.fusion.server.utils.IcebergTableUtil;
import io.olake.fusion.server.utils.Telemetry;
import io.olake.fusion.table.BasicTableSnapshot;
import io.olake.fusion.table.TableHealth;
import org.apache.iceberg.Snapshot;

import java.util.concurrent.TimeUnit;

/**
 * Checks the health of Iceberg tables on its own schedule and threads. A failure here never affects
 * any of the happy paths.
 *
 * <p>Every Iceberg table is checked, whether optimizing is on or off. The result is stored in the
 * table summary with the snapshot it was checked on, and is worked out again once the table's
 * current snapshot changes, or once a day so that time-based checks (snapshot buildup) stay
 * current.
 */
public class TableHealthScoreExecutor extends PeriodicTableScheduler {

  /** A table whose snapshot has not changed is checked again after this long. */
  static final long RECHECK_INTERVAL_MS = TimeUnit.DAYS.toMillis(1);

  private final long interval;

  public TableHealthScoreExecutor(TableService tableService, int poolSize, long interval) {
    super(tableService, poolSize);
    this.interval = interval;
  }

  @Override
  protected boolean enabled(TableRuntime tableRuntime) {
    return tableRuntime instanceof DefaultTableRuntime
        && TableFormat.ICEBERG.equals(tableRuntime.getFormat());
  }

  @Override
  protected long getNextExecutingTime(TableRuntime tableRuntime) {
    return interval;
  }

  // first runs one interval after the table refreshes that start with Fusion
  @Override
  protected long getExecutorDelay() {
    return interval;
  }

  @Override
  public void execute(TableRuntime tableRuntime) {
    try {
      check((DefaultTableRuntime) tableRuntime, false);
    } catch (Throwable t) {
      logger.warn("Failed to check health of table {}", tableRuntime.getTableIdentifier(), t);
      Telemetry.getInstance()
          .trackFailure(Command.EVALUATE_TABLE_HEALTH, errorSource(tableRuntime), t);
    }
  }

  /**
   * Checks one table and stores the result.
   *
   * @param force check even when the snapshot is unchanged and the last check is recent
   * @return the stored health, or null when the table has no snapshot yet
   */
  public TableHealth check(DefaultTableRuntime runtime, boolean force) {
    // loaded fresh, so a snapshot committed since the table's last refresh is checked too
    FusionTable table = loadTable(runtime);
    Snapshot snapshot = table.table().currentSnapshot();
    if (snapshot == null) {
      return null;
    }
    long snapshotId = snapshot.snapshotId();
    long now = System.currentTimeMillis();

    TableHealth last = runtime.getTableHealth();
    if (!force
        && last != null
        && last.getSnapshotId() == snapshotId
        && now - last.getCheckedAt() < RECHECK_INTERVAL_MS) {
      return last;
    }
    // pending input for the table summary metrics, only used while optimizing is on: worked out
    // when the health is, so on the same snapshot
    if (runtime.getOptimizingConfig().isEnabled()) {
      runtime.setTableSummary(
          IcebergTableUtil.createOptimizingEvaluator(
                  runtime, table, new BasicTableSnapshot(snapshotId), Integer.MAX_VALUE)
              .getPendingInput());
    }
    TableHealth health =
        TableHealthCalculator.calculate(
            table.table(),
            snapshot,
            runtime.getOptimizingConfig(),
            TimeUnit.MINUTES.toMillis(runtime.getTableConfiguration().getSnapshotTTLMinutes()),
            now);
    runtime.setTableHealth(health);
    return health;
  }
}

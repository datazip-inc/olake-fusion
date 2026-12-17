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
import io.olake.fusion.server.health.HealthHistoryStore;
import io.olake.fusion.server.health.HealthPartitionStore;
import io.olake.fusion.server.health.PartitionRows;
import io.olake.fusion.server.health.RunHealthStore;
import io.olake.fusion.server.health.TableHealthCalculator;
import io.olake.fusion.server.optimizing.maintainer.TableMaintainerFactory;
import io.olake.fusion.server.scheduler.PeriodicTableScheduler;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.server.table.TableService;
import io.olake.fusion.server.utils.Command;
import io.olake.fusion.server.utils.IcebergTableUtil;
import io.olake.fusion.server.utils.Telemetry;
import io.olake.fusion.table.BasicTableSnapshot;
import io.olake.fusion.table.TableHealth;
import org.apache.iceberg.Snapshot;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Checks the health of Iceberg tables on its own schedule and threads. A failure here never affects
 * any of the happy paths.
 *
 * <p>Every Iceberg table is checked, whether optimizing is on or off. The result is stored in the
 * table summary with the snapshot it was checked on. It is worked out again when the table's
 * current snapshot changes (from the files the new snapshots added and removed), when the count of
 * snapshots past the keep time changes, and once a day with a full scan of every manifest. Between
 * those, each check only moves the stored result's checkedAt.
 *
 * <p>Bootstrap: a table without a stored result, or with one stored before incremental checks, gets
 * a full scan on its first check. First checks after a start are spread over {@link
 * #START_SPREAD_MS}; a table added later is not held back by that.
 */
public class TableHealthScoreExecutor extends PeriodicTableScheduler {

  /**
   * First checks after a start are spread over this long, so a lake upgraded from a release without
   * stored counts does not run every table's full scan at once.
   */
  static final long START_SPREAD_MS = TimeUnit.MINUTES.toMillis(5);

  private final long interval;
  // checks asked for outside the schedule, one per table at a time
  private final Map<Long, CompletableFuture<TableHealth>> pendingChecks = new ConcurrentHashMap<>();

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
  protected long getStartDelay() {
    return super.getStartDelay() + ThreadLocalRandom.current().nextLong(START_SPREAD_MS);
  }

  // the spread is for the tables known at start; a new table gets its score without that wait
  @Override
  public void handleTableAdded(FusionTable table, TableRuntime tableRuntime) {
    scheduleIfNecessary(tableRuntime, super.getStartDelay());
  }

  @Override
  public void handleTableRemoved(TableRuntime tableRuntime) {
    long tableId = tableRuntime.getTableIdentifier().getId();
    try {
      HealthPartitionStore.getInstance().delete(tableId);
    } catch (Exception e) {
      logger.warn("Failed to delete health partitions of table {}", tableId, e);
    }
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
   * Reloads the table's properties into its runtime now, as the refresh of every table does once a
   * minute, so a settings change (optimizing on or off, crons, target size, snapshot expiry) shows
   * at once.
   */
  public void refreshSettings(DefaultTableRuntime runtime) {
    FusionTable table = loadTable(runtime);
    // a catalog with caching on (Iceberg's default) can return the table as it was before the
    // change: read its current metadata
    table.table().refresh();
    runtime.refresh(table);
  }

  /**
   * Checks the table now, whatever its snapshot, on this executor's threads. When a check asked for
   * this way is already running for the table, its result is returned instead, so asking twice
   * costs one check.
   *
   * @return the stored health; null when the table has no snapshot yet
   */
  public CompletableFuture<TableHealth> checkAsync(DefaultTableRuntime runtime) {
    long tableId = runtime.getTableIdentifier().getId();
    CompletableFuture<TableHealth> created = new CompletableFuture<>();
    CompletableFuture<TableHealth> current =
        pendingChecks.compute(
            tableId, (id, running) -> running != null && !running.isDone() ? running : created);
    if (current == created) {
      submit(
          () -> {
            try {
              created.complete(check(runtime, true));
            } catch (Throwable t) {
              logger.warn("Failed to check health of table {}", runtime.getTableIdentifier(), t);
              created.completeExceptionally(t);
            } finally {
              pendingChecks.remove(tableId, created);
            }
          });
    }
    return current;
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
    // the same limits snapshot expiry uses
    long mustOlderThan =
        TableMaintainerFactory.createIcebergMaintainer(table, runtime).mustOlderThan(now);
    int minCount = runtime.getTableConfiguration().getSnapshotMinCount();
    if (!force
        && last != null
        && last.getSnapshotId() == snapshotId
        && now - last.getLastFullScanAt() < TableHealthCalculator.FULL_SCAN_INTERVAL_MS) {
      // nothing committed since the last check: only snapshot buildup moves with time, and
      // counting it uses the loaded metadata only
      long expired =
          TableHealthCalculator.countExpiredSnapshots(table.table(), mustOlderThan, minCount);
      if (last.getCounts().getExpiredSnapshots() == expired) {
        // the same health, confirmed now: only checkedAt moves, so "checked N min ago" stays true.
        // An update of the table's summary row; no history row.
        TableHealth confirmed = last.withCheckedAt(now);
        runtime.setTableHealth(confirmed);
        return confirmed;
      }
    }
    // pending input for the table summary metrics, only used while optimizing is on: worked out
    // when the health is, so on the same snapshot
    if (runtime.getOptimizingConfig().isEnabled()) {
      runtime.setTableSummary(
          IcebergTableUtil.createOptimizingEvaluator(
                  runtime, table, new BasicTableSnapshot(snapshotId), Integer.MAX_VALUE)
              .getPendingInput());
    }
    long tableId = runtime.getTableIdentifier().getId();
    HealthPartitionStore store = HealthPartitionStore.getInstance();
    PartitionRows partitions = store.rowsOf(tableId);
    TableHealth health =
        TableHealthCalculator.calculate(
            table.table(),
            snapshot,
            runtime.getOptimizingConfig(),
            mustOlderThan,
            minCount,
            now,
            last,
            partitions);
    // the partition counts with a history row first, in one transaction: a failure leaves them
    // and the last health as they were
    store.save(tableId, partitions, HealthHistoryStore.row(tableId, snapshot, health));
    runtime.setTableHealth(health);
    try {
      HealthHistoryStore.getInstance().cleanUp();
    } catch (Exception e) {
      logger.warn("Failed to clean up health history of table {}", runtime.getTableIdentifier(), e);
    }
    try {
      RunHealthStore.getInstance().recordAfter(tableId, health);
    } catch (Exception e) {
      logger.warn(
          "Failed to record health after runs of table {}", runtime.getTableIdentifier(), e);
    }
    return health;
  }
}

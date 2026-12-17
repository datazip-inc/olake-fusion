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
import org.apache.iceberg.Table;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Checks the health of every Iceberg table, whether optimizing is on or off, on its own schedule
 * and threads. A failure here never affects any of the happy paths.
 *
 * <p>A check works the health out again when the table's current snapshot changed (from the files
 * the new snapshots added and removed), when the count of snapshots past the keep time changed, and
 * once a day with a full scan of every manifest. Otherwise it only moves the stored health's
 * checkedAt.
 *
 * <p>A table is checked once at a time. Checks come from the schedule, and are asked for after a
 * run and by a refresh; a scheduled check is skipped while another runs, an asked-for one waits for
 * it.
 *
 * <p>A table without a stored health gets a full scan on its first check. First checks after a
 * start are spread over {@link #START_SPREAD_MS}; a table added later is not held back by that.
 */
public class TableHealthScoreExecutor extends PeriodicTableScheduler {

  /**
   * First checks after a start are spread over this long, so a lake upgraded from a release without
   * stored counts does not run every table's full scan at once.
   */
  static final long START_SPREAD_MS = TimeUnit.MINUTES.toMillis(5);

  private final long interval;
  // table id → the check running for it, so a table is checked once at a time
  private final Map<Long, ReentrantLock> locks = new ConcurrentHashMap<>();
  // table id → the asked-for check of it not done yet, so asking twice costs one check
  private final Map<Long, CompletableFuture<TableHealth>> askedChecks = new ConcurrentHashMap<>();

  public TableHealthScoreExecutor(TableService tableService, int poolSize, long interval) {
    super(tableService, poolSize);
    this.interval = interval;
  }

  // ---- schedule ----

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

  // the spread is for the tables known at start; a new table gets its health without that wait
  @Override
  public void handleTableAdded(FusionTable table, TableRuntime tableRuntime) {
    scheduleIfNecessary(tableRuntime, super.getStartDelay());
  }

  // ---- entry points ----

  /** The scheduled check; skipped while another check of the table runs. */
  @Override
  public void execute(TableRuntime tableRuntime) {
    ReentrantLock lock = lockOf(tableRuntime);
    if (!lock.tryLock()) {
      return;
    }
    try {
      check((DefaultTableRuntime) tableRuntime, false);
    } catch (Throwable t) {
      logger.warn("Failed to check health of table {}", tableRuntime.getTableIdentifier(), t);
      Telemetry.getInstance()
          .trackFailure(Command.EVALUATE_TABLE_HEALTH, errorSource(tableRuntime), t);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Asks for a check now (after a run, or by a refresh), whatever the snapshot, on this executor's
   * threads. It waits for a check of the table that is running; when one asked for is already
   * pending, that one is returned.
   *
   * @return the stored health; null when the table has no snapshot yet
   */
  public CompletableFuture<TableHealth> checkAsync(DefaultTableRuntime runtime) {
    CompletableFuture<TableHealth> mine = new CompletableFuture<>();
    CompletableFuture<TableHealth> pending =
        askedChecks.compute(
            runtime.getTableIdentifier().getId(),
            (id, running) -> running != null && !running.isDone() ? running : mine);
    if (pending == mine) {
      submit(() -> runAsked(runtime, mine));
    }
    return pending;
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

  // ---- the check ----

  /**
   * Checks one table and stores the result.
   *
   * @param asked asked for (after a run, or by a refresh): reload the table's settings, work the
   *     health out whatever the snapshot, and give health-after to the runs waiting for it
   * @return the stored health, or null when the table has no snapshot yet
   */
  public TableHealth check(DefaultTableRuntime runtime, boolean asked) {
    // 1. the table as it is now: loaded fresh, so a snapshot committed since its refresh counts
    FusionTable table = loadTable(runtime);
    if (asked) {
      // a settings change saved just before (optimizing on or off, crons, target size, snapshot
      // expiry) shows at once, as the refresh of every table would show it within a minute. A
      // catalog with caching on (Iceberg's default) can return old metadata: read the current one
      table.table().refresh();
      runtime.refresh(table);
    }
    Snapshot snapshot = table.table().currentSnapshot();
    if (snapshot == null) {
      return null;
    }
    long now = System.currentTimeMillis();
    // the same limits snapshot expiry uses
    long mustOlderThan =
        TableMaintainerFactory.createIcebergMaintainer(table, runtime).mustOlderThan(now);
    int minCount = runtime.getTableConfiguration().getSnapshotMinCount();

    // 2. nothing changed: the last health holds, confirmed now
    TableHealth last = runtime.getTableHealth();
    if (!asked && unchanged(table.table(), snapshot, last, mustOlderThan, minCount, now)) {
      TableHealth confirmed = last.withCheckedAt(now);
      runtime.setTableHealth(confirmed);
      return confirmed;
    }

    // 3. work the health out
    long tableId = runtime.getTableIdentifier().getId();
    HealthPartitionStore store = HealthPartitionStore.getInstance();
    PartitionRows partitions = store.rowsOf(tableId);
    updatePendingInput(runtime, table, snapshot);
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

    // 4. store it: the partition counts with a history row first, in one transaction (a failure
    // leaves them and the last health as they were), then the table summary, and health-after of
    // the runs waiting for it
    store.save(tableId, partitions, HealthHistoryStore.row(tableId, snapshot, health));
    runtime.setTableHealth(health);
    bestEffort("clean up health history", runtime, HealthHistoryStore.getInstance()::cleanUp);
    if (asked) {
      bestEffort(
          "record health after runs",
          runtime,
          () -> RunHealthStore.getInstance().recordAfter(tableId, health));
    }
    return health;
  }

  /**
   * True when the last health still holds: the same snapshot, the daily full scan not due, and the
   * same count of snapshots past the keep time (which moves with time alone).
   */
  private static boolean unchanged(
      Table table,
      Snapshot snapshot,
      TableHealth last,
      long mustOlderThan,
      int minCount,
      long now) {
    return last != null
        && last.getSnapshotId() == snapshot.snapshotId()
        && now - last.getLastFullScanAt() < TableHealthCalculator.FULL_SCAN_INTERVAL_MS
        && last.getCounts().getExpiredSnapshots()
            == TableHealthCalculator.countExpiredSnapshots(table, mustOlderThan, minCount);
  }

  // pending input for the table summary metrics, used only while optimizing is on: worked out with
  // the health, so on the same snapshot
  private static void updatePendingInput(
      DefaultTableRuntime runtime, FusionTable table, Snapshot snapshot) {
    if (runtime.getOptimizingConfig().isEnabled()) {
      runtime.setTableSummary(
          IcebergTableUtil.createOptimizingEvaluator(
                  runtime, table, new BasicTableSnapshot(snapshot.snapshotId()), Integer.MAX_VALUE)
              .getPendingInput());
    }
  }

  // ---- helpers ----

  private void runAsked(DefaultTableRuntime runtime, CompletableFuture<TableHealth> future) {
    ReentrantLock lock = lockOf(runtime);
    lock.lock();
    try {
      future.complete(check(runtime, true));
    } catch (Throwable t) {
      logger.warn("Failed to check health of table {}", runtime.getTableIdentifier(), t);
      future.completeExceptionally(t);
    } finally {
      lock.unlock();
      askedChecks.remove(runtime.getTableIdentifier().getId(), future);
    }
  }

  private ReentrantLock lockOf(TableRuntime tableRuntime) {
    return locks.computeIfAbsent(
        tableRuntime.getTableIdentifier().getId(), id -> new ReentrantLock());
  }

  // a failure is logged; the check goes on
  private void bestEffort(String what, DefaultTableRuntime runtime, Runnable step) {
    try {
      step.run();
    } catch (Exception e) {
      logger.warn("Failed to {} of table {}", what, runtime.getTableIdentifier(), e);
    }
  }
}

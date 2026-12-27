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

package io.olake.fusion.server.health;

import io.olake.fusion.op.SnapshotSummary;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.health.PartitionFileCounts.PartitionCount;
import io.olake.fusion.server.persistence.HealthHistoryRow;
import io.olake.fusion.server.persistence.HealthPartitionRow;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.TableHealthHistoryMapper;
import io.olake.fusion.server.persistence.mapper.TableHealthPartitionMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.table.HealthCheckResult;
import io.olake.fusion.table.TableHealth;
import io.olake.fusion.utils.JacksonUtil;
import org.apache.amoro.shade.guava32.com.google.common.collect.Iterables;
import org.apache.iceberg.Snapshot;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * All health reads and writes in the database, besides the table summary: the data files per
 * partition ({@code table_health_partition}), one history row per checked snapshot ({@code
 * table_health_history}), health-after of the runs waiting for it, and the rows and runs the
 * history API shows. The partitions and the history row are written in one transaction, so the
 * table's last history row gives the snapshot the partitions are at.
 *
 * <p>Created once by {@code FusionServiceContainer} and passed to the health job, the expiring job
 * and {@code TableController}; {@code HealthInfoUtil.toHistory} turns the history reads into the
 * API's response.
 */
public class HealthStore extends PersistentBase {
  /** History rows are kept 7 days, and at most {@code keepPerTable} per table. */
  public static final long KEEP_MS = TimeUnit.DAYS.toMillis(7);

  // rows per statement, well below Postgres' limit on parameters
  private static final int BATCH = 1000;
  private static final long CLEANUP_INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
  // a run's commit is normally checked within a minute, so only the latest runs can be waiting
  private static final int RUNS_TO_SCAN = 10;
  // an older run without health-after keeps none, rather than get a much later health
  private static final long RUN_MAX_AGE_MS = TimeUnit.DAYS.toMillis(1);
  // a run that commits inside the history range may have started before it
  private static final long RUN_LOOKBACK_MS = TimeUnit.DAYS.toMillis(1);

  private final AtomicLong lastCleanup = new AtomicLong();

  // ---- partitions ----

  /** The table's stored partitions, for one check. */
  public PartitionRows rowsOf(long tableId) {
    return new PartitionRows((snapshotId, keys) -> partitions(tableId, snapshotId, keys));
  }

  /**
   * The stored partitions among {@code keys}, or null when the last stored check was not at {@code
   * snapshotId}, so they cannot be added on to.
   */
  Map<String, PartitionCount> partitions(long tableId, long snapshotId, Collection<String> keys) {
    Long last =
        getAs(TableHealthHistoryMapper.class, mapper -> mapper.selectLastCheckedSnapshot(tableId));
    if (last == null || last != snapshotId) {
      return null;
    }
    Map<String, PartitionCount> found = new HashMap<>();
    for (List<String> batch : Iterables.partition(keys, BATCH)) {
      for (HealthPartitionRow row :
          getAs(TableHealthPartitionMapper.class, mapper -> mapper.selectRows(tableId, batch))) {
        found.put(
            row.getPartitionKey(),
            new PartitionCount(row.getDataFiles(), row.getSmallFiles(), row.getMediumFiles()));
      }
    }
    return found;
  }

  /**
   * Stores a check: its partitions and the history row of the checked snapshot, in one transaction.
   * After a full scan the partitions replace the table's rows; otherwise they update the partitions
   * they hold, and those left with no data file are deleted.
   */
  public void save(long tableId, PartitionRows rows, Snapshot snapshot, TableHealth health) {
    boolean fullScan = rows.replacesAll();
    HealthHistoryRow history = historyRow(tableId, snapshot, health);
    List<HealthPartitionRow> upsert = new ArrayList<>();
    List<String> delete = new ArrayList<>();
    rows.counted()
        .partitions()
        .forEach(
            (key, c) -> {
              if (c.dataFiles() > 0) {
                upsert.add(
                    new HealthPartitionRow(key, c.dataFiles(), c.smallFiles(), c.mediumFiles()));
              } else {
                delete.add(key);
              }
            });
    doAsTransaction(
        () ->
            doAs(
                TableHealthPartitionMapper.class,
                mapper -> {
                  if (fullScan) {
                    mapper.deleteAllRows(tableId);
                  }
                  for (List<String> batch : Iterables.partition(delete, BATCH)) {
                    mapper.deleteRows(tableId, batch);
                  }
                  for (List<HealthPartitionRow> batch : Iterables.partition(upsert, BATCH)) {
                    mapper.upsertRows(tableId, batch);
                  }
                }),
        () -> doAs(TableHealthHistoryMapper.class, mapper -> mapper.upsert(history)));
  }

  /** Deletes a removed table's partitions. */
  public void delete(long tableId) {
    doAs(TableHealthPartitionMapper.class, mapper -> mapper.deleteAllRows(tableId));
  }

  // ---- runs ----

  /**
   * Writes health-after to the table's recent runs that committed a snapshot and have none yet: the
   * first check after a run, on demand or of a new snapshot, gives its health-after, whatever
   * snapshot it saw (another writer may have committed in between). The keys and their format are
   * {@link RunHealthSummary}'s.
   */
  public void recordAfter(long tableId, TableHealth health) {
    String after = RunHealthSummary.encode(health);
    if (after == null) {
      return;
    }
    long now = System.currentTimeMillis();
    List<TableProcessMeta> runs =
        getAs(
            TableProcessMapper.class,
            mapper -> mapper.selectLatestProcesses(tableId, ProcessStatus.SUCCESS, RUNS_TO_SCAN));
    for (TableProcessMeta run : runs) {
      Map<String, String> summary = run.getSummary();
      if (summary == null
          || !summary.containsKey(RunHealthSummary.COMMITTED_SNAPSHOT)
          || summary.containsKey(RunHealthSummary.HEALTH_AFTER)
          || now - run.getFinishTime() >= RUN_MAX_AGE_MS) {
        continue;
      }
      Map<String, String> updated = new HashMap<>(summary);
      updated.put(RunHealthSummary.HEALTH_AFTER, after);
      doAs(
          TableProcessMapper.class,
          mapper -> mapper.updateProcessSummary(run.getProcessId(), updated));
    }
  }

  // ---- history ----

  /**
   * At most once an hour, deletes history rows last checked over 7 days ago (so a dropped table's
   * history goes too) and each table's rows past its newest {@code keepPerTable}.
   */
  public void cleanUp(int keepPerTable) {
    long now = System.currentTimeMillis();
    long last = lastCleanup.get();
    if (now - last >= CLEANUP_INTERVAL_MS && lastCleanup.compareAndSet(last, now)) {
      doAs(
          TableHealthHistoryMapper.class,
          mapper -> {
            mapper.deleteCheckedBefore(now - KEEP_MS);
            // ranks rows only for the tables over the limit, usually none
            for (long overLimit : mapper.selectTablesOverLimit(keepPerTable)) {
              mapper.deleteOverLimit(overLimit, keepPerTable);
            }
          });
    }
  }

  /** The table's history rows committed at or after {@code from}, oldest first. */
  public List<HealthHistoryRow> rowsSince(long tableId, long from) {
    return getAs(TableHealthHistoryMapper.class, mapper -> mapper.selectSince(tableId, from));
  }

  /**
   * The table's successful runs that may have committed a snapshot at or after {@code from}, by the
   * snapshot each one committed.
   */
  public Map<String, TableProcessMeta> runsBySnapshot(long tableId, long from) {
    Map<String, TableProcessMeta> runs = new HashMap<>();
    for (TableProcessMeta run :
        getAs(
            TableProcessMapper.class,
            mapper ->
                mapper.selectProcessesSince(
                    tableId, ProcessStatus.SUCCESS, from - RUN_LOOKBACK_MS))) {
      String committed = RunHealthSummary.committedSnapshot(run.getSummary());
      if (committed != null) {
        runs.put(committed, run);
      }
    }
    return runs;
  }

  /** The table's failed runs created at or after {@code from}. */
  public int failedRunsSince(long tableId, long from) {
    return getAs(
        TableProcessMapper.class,
        mapper -> mapper.countProcessesSince(tableId, ProcessStatus.FAILED, from));
  }

  // the history row of the checked snapshot
  static HealthHistoryRow historyRow(long tableId, Snapshot snapshot, TableHealth health) {
    Map<String, String> summary = snapshot.summary() == null ? Map.of() : snapshot.summary();
    HealthHistoryRow row = new HealthHistoryRow();
    row.setTableId(tableId);
    row.setSnapshotId(snapshot.snapshotId());
    row.setCommitTime(snapshot.timestampMillis());
    row.setCheckedAt(health.checkedAt());
    row.setOperation(snapshot.operation());
    row.setProducer(
        summary.getOrDefault(
            SnapshotSummary.SNAPSHOT_PRODUCER, SnapshotSummary.SNAPSHOT_PRODUCER_DEFAULT));
    row.setScore(health.score());
    row.setChecks(encodeChecks(health));
    return row;
  }

  // every check's value, in the order the APIs return checks
  private static String encodeChecks(TableHealth health) {
    Map<String, Double> values = new LinkedHashMap<>();
    for (HealthCheckResult check : health.checks()) {
      values.put(check.check(), check.value());
    }
    return JacksonUtil.toJSONString(values);
  }
}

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

import static org.apache.iceberg.SnapshotSummary.ADDED_DELETE_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.ADDED_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.DELETED_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.REMOVED_DELETE_FILES_PROP;

import io.olake.fusion.op.SnapshotSummary;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.persistence.HealthHistoryRow;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.TableHealthHistoryMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.table.HealthCheckResult;
import io.olake.fusion.table.TableHealth;
import io.olake.fusion.utils.JacksonUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.util.PropertyUtil;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Health over time: one row per checked snapshot in {@code table_health_history}, kept 7 days, and
 * the runs and failed runs API 4 shows with them. {@code HealthInfoUtil.toHistory} turns them into
 * the API's points.
 */
public class HealthHistoryStore extends PersistentBase {
  /** Rows are kept 7 days, and at most one per minute for those 7 days per table. */
  public static final long KEEP_MS = TimeUnit.DAYS.toMillis(7);

  public static final int MAX_ROWS_PER_TABLE = 7 * 24 * 60;
  private static final long CLEANUP_INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
  // a run that commits inside the range may have started before it
  private static final long RUN_LOOKBACK_MS = TimeUnit.DAYS.toMillis(1);

  private static final HealthHistoryStore INSTANCE = new HealthHistoryStore();

  private final AtomicLong lastCleanup = new AtomicLong();

  public static HealthHistoryStore getInstance() {
    return INSTANCE;
  }

  /**
   * Stores the health of the checked snapshot. At most once an hour, deletes rows last checked over
   * 7 days ago (so a dropped table's history goes too) and each table's rows past its newest 10,080
   * (one a minute for 7 days).
   */
  public void record(long tableId, Snapshot snapshot, TableHealth health) {
    Map<String, String> summary = snapshot.summary() == null ? Map.of() : snapshot.summary();
    HealthHistoryRow row = new HealthHistoryRow();
    row.setTableId(tableId);
    row.setSnapshotId(snapshot.snapshotId());
    row.setCommitTime(snapshot.timestampMillis());
    row.setCheckedAt(health.getCheckedAt());
    row.setOperation(snapshot.operation());
    row.setProducer(
        summary.getOrDefault(
            SnapshotSummary.SNAPSHOT_PRODUCER, SnapshotSummary.SNAPSHOT_PRODUCER_DEFAULT));
    row.setAddedFiles(sum(summary, ADDED_FILES_PROP) + sum(summary, ADDED_DELETE_FILES_PROP));
    row.setDeletedFiles(sum(summary, DELETED_FILES_PROP) + sum(summary, REMOVED_DELETE_FILES_PROP));
    row.setRecords(health.getCounts().getRecords());
    row.setScore(health.getScore());
    row.setChecks(encodeChecks(health));
    doAs(TableHealthHistoryMapper.class, mapper -> mapper.upsert(row));

    long now = System.currentTimeMillis();
    long last = lastCleanup.get();
    if (now - last >= CLEANUP_INTERVAL_MS && lastCleanup.compareAndSet(last, now)) {
      doAs(
          TableHealthHistoryMapper.class,
          mapper -> {
            mapper.deleteCheckedBefore(now - KEEP_MS);
            mapper.deleteOverLimit(MAX_ROWS_PER_TABLE);
          });
    }
  }

  /** The table's rows committed at or after {@code from}, oldest first. */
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
      String committed =
          run.getSummary() == null
              ? null
              : run.getSummary().get(RunHealthSummary.COMMITTED_SNAPSHOT);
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

  /** A row's check values, by check id, in the order the APIs return checks. */
  @SuppressWarnings("unchecked")
  public static Map<String, Double> checkValues(HealthHistoryRow row) {
    return JacksonUtil.parseObject(row.getChecks(), LinkedHashMap.class);
  }

  private static long sum(Map<String, String> summary, String key) {
    return PropertyUtil.propertyAsLong(summary, key, 0);
  }

  // every check's value, in the order the APIs return checks
  private static String encodeChecks(TableHealth health) {
    Map<String, Double> values = new LinkedHashMap<>();
    for (HealthCheckResult check : health.getChecks()) {
      values.put(check.getCheck(), check.getValue());
    }
    return JacksonUtil.toJSONString(values);
  }
}

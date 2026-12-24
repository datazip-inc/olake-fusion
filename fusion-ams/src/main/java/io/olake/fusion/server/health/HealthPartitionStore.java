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

import io.olake.fusion.server.persistence.HealthHistoryRow;
import io.olake.fusion.server.persistence.HealthPartitionRow;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.TableHealthHistoryMapper;
import io.olake.fusion.server.persistence.mapper.TableHealthPartitionMapper;
import org.apache.amoro.shade.guava32.com.google.common.collect.Iterables;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Data files per partition of each table, in {@code table_health_partition}. A check reads only the
 * partitions its new snapshots touched. They are stored with the check's history row, so the
 * table's last history row gives the snapshot they are at.
 */
public class HealthPartitionStore extends PersistentBase {
  // rows per statement, well below Postgres' limit on parameters
  private static final int BATCH = 1000;

  private static final HealthPartitionStore INSTANCE = new HealthPartitionStore();

  public static HealthPartitionStore getInstance() {
    return INSTANCE;
  }

  /**
   * The stored partitions among {@code keys}, or null when the last stored check was not at {@code
   * snapshotId}, so they cannot be added on to.
   */
  public Map<String, int[]> partitions(long tableId, long snapshotId, Collection<String> keys) {
    Long last =
        getAs(TableHealthHistoryMapper.class, mapper -> mapper.selectLastCheckedSnapshot(tableId));
    if (last == null || last != snapshotId) {
      return null;
    }
    Map<String, int[]> found = new HashMap<>();
    for (List<String> batch : Iterables.partition(keys, BATCH)) {
      for (HealthPartitionRow row :
          getAs(TableHealthPartitionMapper.class, mapper -> mapper.selectRows(tableId, batch))) {
        found.put(
            row.getPartitionKey(),
            new int[] {row.getDataFiles(), row.getSmallFiles(), row.getMediumFiles()});
      }
    }
    return found;
  }

  /**
   * Stores a check's partitions and its history row in one transaction: after a full scan the
   * partitions replace the table's rows; otherwise they update the partitions they hold, and those
   * left with no data file are deleted.
   */
  public void save(long tableId, PartitionRows rows, HealthHistoryRow history) {
    boolean fullScan = rows.replacesAll();
    PartitionFileCounts partitions = rows.counted();
    List<HealthPartitionRow> upsert = new ArrayList<>();
    List<String> delete = new ArrayList<>();
    partitions
        .partitions()
        .forEach(
            (key, c) -> {
              if (c[PartitionFileCounts.DATA_FILES] > 0) {
                upsert.add(
                    new HealthPartitionRow(
                        key,
                        c[PartitionFileCounts.DATA_FILES],
                        c[PartitionFileCounts.SMALL_FILES],
                        c[PartitionFileCounts.MEDIUM_FILES]));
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

  /** The table's stored partitions, for one check. */
  public PartitionRows rowsOf(long tableId) {
    return new PartitionRows() {
      @Override
      protected Map<String, int[]> stored(long snapshotId, Collection<String> keys) {
        return partitions(tableId, snapshotId, keys);
      }
    };
  }

  /** Deletes a removed table's rows. */
  public void delete(long tableId) {
    doAs(TableHealthPartitionMapper.class, mapper -> mapper.deleteAllRows(tableId));
  }
}

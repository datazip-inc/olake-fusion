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

import io.olake.fusion.table.HealthCounts;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Data files per partition: all of them, small ones and medium ones. Runs merge small files with
 * small ones and medium files with medium ones, so the only one of its size in a partition (the
 * file a compaction leaves over) is not counted as one a run can merge. Holds the partitions one
 * check touched, or every partition after a full scan; {@link HealthPartitionStore} keeps them
 * between checks.
 */
final class PartitionFileCounts {
  static final int DATA_FILES = 0;
  // HealthCounts.sizeClass: 1 small, 2 medium
  static final int SMALL_FILES = 1;
  static final int MEDIUM_FILES = 2;

  // partition key → data files, small files, medium files
  private final Map<String, int[]> partitions;

  PartitionFileCounts() {
    this(new HashMap<>());
  }

  PartitionFileCounts(Map<String, int[]> partitions) {
    this.partitions = partitions;
  }

  /** The partition's key: spec id and partition path, e.g. {@code 1/day=2026-12-17}. */
  static String key(Table table, DataFile file) {
    return file.specId() + "/" + table.specs().get(file.specId()).partitionToPath(file.partition());
  }

  /** Adds (sign 1) or removes (sign -1) a data file. */
  void add(Table table, HealthCounts limits, DataFile file, int sign) {
    int[] counts = partitions.computeIfAbsent(key(table, file), k -> new int[3]);
    counts[DATA_FILES] += sign;
    int sizeClass = limits.sizeClass(file.fileSizeInBytes());
    if (sizeClass != 0) {
      counts[sizeClass] += sign;
    }
  }

  /**
   * These changed partitions after the change, given the same partitions before it (a partition
   * missing there is new); null when a count would go below zero, which only drift causes.
   */
  PartitionFileCounts after(PartitionFileCounts before) {
    Map<String, int[]> after = new HashMap<>();
    for (Map.Entry<String, int[]> change : partitions.entrySet()) {
      int[] was = before.partitions.getOrDefault(change.getKey(), new int[3]);
      int[] now = new int[3];
      for (int i = 0; i < 3; i++) {
        now[i] = was[i] + change.getValue()[i];
        if (now[i] < 0) {
          return null;
        }
      }
      after.put(change.getKey(), now);
    }
    return new PartitionFileCounts(after);
  }

  /** Small files that are the only small file in their partition. */
  long loneSmallFiles() {
    return lone(SMALL_FILES);
  }

  /** Medium files that are the only medium file in their partition. */
  long loneMediumFiles() {
    return lone(MEDIUM_FILES);
  }

  Set<String> keys() {
    return partitions.keySet();
  }

  Map<String, int[]> partitions() {
    return partitions;
  }

  boolean isEmpty() {
    return partitions.isEmpty();
  }

  private long lone(int sizeClass) {
    return partitions.values().stream().filter(c -> c[sizeClass] == 1).count();
  }
}

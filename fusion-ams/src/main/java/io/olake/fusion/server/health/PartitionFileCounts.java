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
 * check touched, or every partition after a full scan; {@link HealthStore} keeps them between
 * checks.
 */
final class PartitionFileCounts {

  /** One partition's data files, small files and medium files. */
  record PartitionCount(int dataFiles, int smallFiles, int mediumFiles) {
    static final PartitionCount NONE = new PartitionCount(0, 0, 0);

    // one data file of this size class (HealthCounts.sizeClass: 1 small, 2 medium), times sign
    static PartitionCount of(int sizeClass, int sign) {
      return new PartitionCount(sign, sizeClass == 1 ? sign : 0, sizeClass == 2 ? sign : 0);
    }

    PartitionCount plus(PartitionCount other) {
      return new PartitionCount(
          dataFiles + other.dataFiles,
          smallFiles + other.smallFiles,
          mediumFiles + other.mediumFiles);
    }

    boolean negative() {
      return dataFiles < 0 || smallFiles < 0 || mediumFiles < 0;
    }
  }

  // partition key → its counts
  private final Map<String, PartitionCount> partitions;

  PartitionFileCounts() {
    this(new HashMap<>());
  }

  PartitionFileCounts(Map<String, PartitionCount> partitions) {
    this.partitions = partitions;
  }

  /** The partition's key: spec id and partition path, e.g. {@code 1/day=2026-12-17}. */
  static String key(Table table, DataFile file) {
    return file.specId() + "/" + table.specs().get(file.specId()).partitionToPath(file.partition());
  }

  /** Adds (sign 1) or removes (sign -1) a data file. */
  void add(Table table, HealthCounts limits, DataFile file, int sign) {
    partitions.merge(
        key(table, file),
        PartitionCount.of(limits.sizeClass(file.fileSizeInBytes()), sign),
        PartitionCount::plus);
  }

  /**
   * These changed partitions after the change, given the same partitions before it (a partition
   * missing there is new); null when a count would go below zero, which only drift causes.
   */
  PartitionFileCounts after(PartitionFileCounts before) {
    Map<String, PartitionCount> after = new HashMap<>();
    for (Map.Entry<String, PartitionCount> change : partitions.entrySet()) {
      PartitionCount now =
          before
              .partitions
              .getOrDefault(change.getKey(), PartitionCount.NONE)
              .plus(change.getValue());
      if (now.negative()) {
        return null;
      }
      after.put(change.getKey(), now);
    }
    return new PartitionFileCounts(after);
  }

  /** Small files that are the only small file in their partition. */
  long unmergeableSmallFiles() {
    return partitions.values().stream().filter(c -> c.smallFiles() == 1).count();
  }

  /** Medium files that are the only medium file in their partition. */
  long unmergeableMediumFiles() {
    return partitions.values().stream().filter(c -> c.mediumFiles() == 1).count();
  }

  Set<String> keys() {
    return partitions.keySet();
  }

  Map<String, PartitionCount> partitions() {
    return partitions;
  }

  boolean isEmpty() {
    return partitions.isEmpty();
  }
}

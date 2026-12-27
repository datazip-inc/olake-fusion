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

import io.olake.fusion.server.health.PartitionFileCounts.PartitionCount;
import io.olake.fusion.table.HealthCounts;

import java.util.Collection;
import java.util.Map;

/**
 * A table's data files per partition: the stored ones, and those one check counted, to store after
 * it ({@link HealthStore#save}). Keeps the unmergeable small and medium files in the check's counts
 * in step with them.
 */
public class PartitionRows {
  /** New snapshots touching more partitions than this are counted with a full scan. */
  static final int MAX_CHANGED_PARTITIONS = 10_000;

  /**
   * Reads the stored partitions among {@code keys} (a partition not stored has no data files), or
   * null when they are not stored as of {@code snapshotId}.
   */
  @FunctionalInterface
  public interface Lookup {
    Map<String, PartitionCount> stored(long snapshotId, Collection<String> keys);
  }

  private final Lookup lookup;
  private PartitionFileCounts counted = new PartitionFileCounts();
  private boolean replaceAll;

  public PartitionRows(Lookup lookup) {
    this.lookup = lookup;
  }

  /**
   * Adds {@code change} on to the partitions stored as of {@code snapshotId}, and moves the
   * unmergeable files in {@code counts} by the change in them. False when the check must scan in
   * full: they are not stored as of that snapshot, too many partitions changed, or a count would go
   * below zero.
   */
  boolean addOn(PartitionFileCounts change, long snapshotId, HealthCounts counts) {
    if (change.keys().size() > MAX_CHANGED_PARTITIONS) {
      return false;
    }
    Map<String, PartitionCount> found = lookup.stored(snapshotId, change.keys());
    if (found == null) {
      return false;
    }
    PartitionFileCounts before = new PartitionFileCounts(found);
    PartitionFileCounts after = change.after(before);
    if (after == null) {
      return false;
    }
    counts.setUnmergeableFiles(
        counts.getUnmergeableSmallFiles()
            + after.unmergeableSmallFiles()
            - before.unmergeableSmallFiles(),
        counts.getUnmergeableMediumFiles()
            + after.unmergeableMediumFiles()
            - before.unmergeableMediumFiles());
    counted = after;
    replaceAll = false;
    return true;
  }

  /** A full scan's partitions: they replace the stored ones, and give the unmergeable files. */
  void replaceAll(PartitionFileCounts all, HealthCounts counts) {
    counts.setUnmergeableFiles(all.unmergeableSmallFiles(), all.unmergeableMediumFiles());
    counted = all;
    replaceAll = true;
  }

  // the partitions the check counted: those it touched, or every one after a full scan
  PartitionFileCounts counted() {
    return counted;
  }

  boolean replacesAll() {
    return replaceAll;
  }
}

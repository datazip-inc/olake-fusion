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

import java.util.Collection;
import java.util.Map;

/**
 * A table's data files per partition: the stored ones, and those one check counted, to store after
 * it ({@link HealthPartitionStore#save}). Keeps the lone small and medium files in the check's
 * counts in step with them.
 */
public abstract class PartitionRows {
  /** New snapshots touching more partitions than this are counted with a full scan. */
  static final int MAX_CHANGED_PARTITIONS = 10_000;

  private PartitionFileCounts counted = new PartitionFileCounts();
  private boolean replaceAll;

  /**
   * The stored partitions among {@code keys} (a partition not stored has no data files), or null
   * when they are not stored as of {@code snapshotId}.
   */
  protected abstract Map<String, int[]> stored(long snapshotId, Collection<String> keys);

  /**
   * Adds {@code change} on to the partitions stored as of {@code snapshotId}, and moves the lone
   * files in {@code counts} by lone(after) − lone(before). False when the check must scan in full:
   * they are not stored as of that snapshot, too many partitions changed, or a count would go below
   * zero.
   */
  boolean addOn(PartitionFileCounts change, long snapshotId, HealthCounts counts) {
    if (change.keys().size() > MAX_CHANGED_PARTITIONS) {
      return false;
    }
    Map<String, int[]> found = stored(snapshotId, change.keys());
    if (found == null) {
      return false;
    }
    PartitionFileCounts before = new PartitionFileCounts(found);
    PartitionFileCounts after = change.after(before);
    if (after == null) {
      return false;
    }
    counts.setLoneFiles(
        counts.getLoneSmallFiles() + after.loneSmallFiles() - before.loneSmallFiles(),
        counts.getLoneMediumFiles() + after.loneMediumFiles() - before.loneMediumFiles());
    counted = after;
    replaceAll = false;
    return true;
  }

  /** A full scan's partitions: they replace the stored ones, and give the lone files. */
  void replaceAll(PartitionFileCounts all, HealthCounts counts) {
    counts.setLoneFiles(all.loneSmallFiles(), all.loneMediumFiles());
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

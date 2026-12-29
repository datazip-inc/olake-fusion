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
import org.apache.amoro.shade.guava32.com.google.common.hash.Hashing;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Small and medium files of each partition of one table, kept in memory between checks. Runs merge
 * small files with small ones and medium files with medium ones, so the only one of its size in a
 * partition (the file a compaction leaves over) is not counted as one a run can merge.
 *
 * <p>Filled by a full scan, then updated with the files each new snapshot added and removed. Only
 * partitions with a small or medium file have an entry, about 90 bytes each. Not thread-safe.
 */
public final class PartitionFileCounts {

  private record Files(int small, int medium) {
    Files plus(Files other) {
      return new Files(small + other.small, medium + other.medium);
    }
  }

  // hash of the partition → its files; 64 bits, so two partitions practically never share one
  private final Map<Long, Files> partitions = new HashMap<>();
  private boolean filled;

  /** False until a full scan has filled the counts, e.g. after a restart. */
  boolean isFilled() {
    return filled;
  }

  /** Starts over, for a full scan to fill. */
  void clear() {
    partitions.clear();
    filled = false;
  }

  void setFilled() {
    filled = true;
  }

  /** Adds (sign 1) or removes (sign -1) a data file; one that is neither size changes nothing. */
  void add(Table table, HealthCounts limits, DataFile file, int sign) {
    // 1 small, 2 medium
    int sizeClass = limits.sizeClass(file.fileSizeInBytes());
    if (sizeClass == 0) {
      return;
    }
    Files change = new Files(sizeClass == 1 ? sign : 0, sizeClass == 2 ? sign : 0);
    partitions.merge(
        key(table, file),
        change,
        (files, added) -> {
          Files sum = files.plus(added);
          // null removes the entry
          return sum.small() == 0 && sum.medium() == 0 ? null : sum;
        });
  }

  // of the spec id and partition path, e.g. 1/day=2026-12-17
  private static long key(Table table, DataFile file) {
    String partition =
        file.specId() + "/" + table.specs().get(file.specId()).partitionToPath(file.partition());
    return Hashing.murmur3_128().hashString(partition, StandardCharsets.UTF_8).asLong();
  }

  /** True when a partition has fewer than no files, which only drift causes. */
  boolean anyNegative() {
    return partitions.values().stream().anyMatch(f -> f.small() < 0 || f.medium() < 0);
  }

  /** Small files that are the only small file in their partition. */
  long unmergeableSmallFiles() {
    return partitions.values().stream().filter(f -> f.small() == 1).count();
  }

  /** Medium files that are the only medium file in their partition. */
  long unmergeableMediumFiles() {
    return partitions.values().stream().filter(f -> f.medium() == 1).count();
  }
}

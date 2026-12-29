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

import io.olake.fusion.config.OptimizingConfig;
import io.olake.fusion.table.HealthCheckResult;
import io.olake.fusion.table.HealthCounts;
import io.olake.fusion.table.TableHealth;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Works out a table's health at one snapshot: every live file is counted, whole table, whether
 * optimizing is on or off. A new snapshot is counted from the last result plus the files each
 * snapshot since then added and removed; a full scan of every manifest is the fallback and runs at
 * least once a day.
 *
 * <pre>
 * added(check) = the check's latency − 1         e.g. position 0.25, equality 0.75
 * latency      = 1 + Σ added(check)              1 + 0.25 + 0.75 = 2
 * score        = 100 ÷ latency                   100 ÷ 2 = 50
 * </pre>
 */
public class TableHealthCalculator {

  private static final Logger LOG = LoggerFactory.getLogger(TableHealthCalculator.class);

  private TableHealthCalculator() {}

  /**
   * Version of the check formulas and limits. Raise it when they change: a stored health of another
   * version is worked out again at the next check, instead of being confirmed.
   */
  public static final int FORMULA_VERSION = 1;

  /** Full scans are repeated at least this often, to correct any drift of incremental counts. */
  public static final long FULL_SCAN_INTERVAL_MS = TimeUnit.DAYS.toMillis(1);

  /** More new snapshots than this since the last result are counted with a full scan. */
  public static final int MAX_INCREMENTAL_SNAPSHOTS = 1000;

  /**
   * The snapshots to check, oldest first: each one committed since {@code previous}, so each gets a
   * history row. Only {@code current} when nothing is new or {@code previous} cannot be carried
   * forward (see {@link #newSnapshots}).
   */
  public static List<Snapshot> snapshotsToCheck(
      Table table, Snapshot current, OptimizingConfig config, TableHealth previous) {
    List<Snapshot> newestFirst = newSnapshots(table, current, previous, emptyCounts(config));
    if (newestFirst == null || newestFirst.isEmpty()) {
      return List.of(current);
    }
    List<Snapshot> oldestFirst = new ArrayList<>(newestFirst);
    Collections.reverse(oldestFirst);
    return oldestFirst;
  }

  /**
   * Works out the table's health at {@code snapshot}. When {@code previous} can be carried forward
   * (see {@link #incrementalPath}), only the manifests the new snapshots wrote are read; otherwise
   * every manifest is. The daily full scan is done only at the {@code latest} snapshot, so the ones
   * before it are still counted from {@code previous}.
   *
   * @param partitions the table's files per partition at {@code previous}, moved on to {@code
   *     snapshot}; a full scan fills them when they are not (a first check, or a restart). When
   *     this throws they are half updated: drop them
   */
  public static TableHealth calculate(
      Table table,
      Snapshot snapshot,
      OptimizingConfig config,
      long mustOlderThan,
      int minCount,
      long now,
      TableHealth previous,
      boolean latest,
      PartitionFileCounts partitions) {
    HealthCounts fresh = emptyCounts(config);
    HealthCounts counts = null;
    long lastFullScanAt = now;
    List<Snapshot> newSnapshots =
        latest
            ? incrementalPath(table, snapshot, previous, fresh, now)
            : newSnapshots(table, snapshot, previous, fresh);
    if (newSnapshots != null && partitions.isFilled()) {
      counts = addOn(previous.counts().copy(), partitions, table, newSnapshots);
      lastFullScanAt = previous.lastFullScanAt();
    }
    boolean incremental = counts != null;
    if (!incremental) {
      counts = scan(table, snapshot, fresh, partitions);
      // also when adding on fell back to a full scan
      lastFullScanAt = now;
    }
    counts.setExpiredSnapshots(countExpiredSnapshots(table, mustOlderThan, minCount));

    TableHealth health = score(counts, snapshot.snapshotId(), now, lastFullScanAt);
    LOG.debug(
        "Checked health of {} at snapshot {} ({}): score {}",
        table.name(),
        snapshot.snapshotId(),
        incremental ? "incremental" : "full scan",
        health.score());
    return health;
  }

  /** Empty counts with the size limits of the table's settings. */
  public static HealthCounts emptyCounts(OptimizingConfig config) {
    return new HealthCounts(config.getTargetSize(), config.fragmentSize(), config.minTargetSize());
  }

  /** The {@link #newSnapshots}, or null also when the daily full scan is due. */
  static List<Snapshot> incrementalPath(
      Table table, Snapshot snapshot, TableHealth previous, HealthCounts fresh, long now) {
    return previous != null && now - previous.lastFullScanAt() >= FULL_SCAN_INTERVAL_MS
        ? null
        : newSnapshots(table, snapshot, previous, fresh);
  }

  /**
   * The snapshots committed since {@code previous} was worked out, newest first (empty when the
   * snapshot is the same), or null when a full scan is needed: no previous result or one stored
   * before incremental checks, a size setting changed, more than {@value
   * #MAX_INCREMENTAL_SNAPSHOTS} new snapshots, or the previous snapshot is not an ancestor of this
   * one (rollback, another branch) or a snapshot in between has expired.
   */
  private static List<Snapshot> newSnapshots(
      Table table, Snapshot snapshot, TableHealth previous, HealthCounts fresh) {
    if (previous == null || !previous.counts().sameSizes(fresh)) {
      return null;
    }
    List<Snapshot> newSnapshots = new ArrayList<>();
    Snapshot current = snapshot;
    while (current.snapshotId() != previous.snapshotId()) {
      newSnapshots.add(current);
      if (newSnapshots.size() > MAX_INCREMENTAL_SNAPSHOTS || current.parentId() == null) {
        return null;
      }
      current = table.snapshot(current.parentId());
      if (current == null) {
        return null;
      }
    }
    return newSnapshots;
  }

  /**
   * Adds on the files each new snapshot added and removed; reads only the manifests those snapshots
   * wrote. Returns null when a count goes below zero, which only drift causes, so a full scan is
   * needed.
   */
  private static HealthCounts addOn(
      HealthCounts counts,
      PartitionFileCounts partitions,
      Table table,
      List<Snapshot> newSnapshots) {
    for (Snapshot s : newSnapshots) {
      if (onlyRewroteManifests(s)) {
        continue;
      }
      for (DataFile file : s.addedDataFiles(table.io())) {
        counts.add(file, 1);
        partitions.add(table, counts, file, 1);
      }
      for (DataFile file : s.removedDataFiles(table.io())) {
        counts.add(file, -1);
        partitions.add(table, counts, file, -1);
      }
      s.addedDeleteFiles(table.io()).forEach(file -> counts.add(file, 1));
      s.removedDeleteFiles(table.io()).forEach(file -> counts.add(file, -1));
    }
    if (counts.anyNegative() || partitions.anyNegative()) {
      LOG.warn(
          "Incremental health counts of {} cannot be added on; scanning in full", table.name());
      return null;
    }
    counts.setUnmergeableFiles(
        partitions.unmergeableSmallFiles(), partitions.unmergeableMediumFiles());
    return counts;
  }

  // rewrite_manifests: no file added or removed, but every manifest it wrote would be read to tell.
  // Only it sets entries-processed; the file counts are left out of the summary when they are 0
  private static boolean onlyRewroteManifests(Snapshot snapshot) {
    Map<String, String> summary = snapshot.summary();
    return DataOperations.REPLACE.equals(snapshot.operation())
        && summary != null
        && summary.containsKey("entries-processed")
        && Stream.of(
                SnapshotSummary.ADDED_FILES_PROP,
                SnapshotSummary.DELETED_FILES_PROP,
                SnapshotSummary.ADDED_DELETE_FILES_PROP,
                SnapshotSummary.REMOVED_DELETE_FILES_PROP)
            .allMatch(count -> "0".equals(summary.getOrDefault(count, "0")));
  }

  /**
   * Counts every live file of the snapshot, and fills {@code partitions}: reads all of its data and
   * delete manifests.
   */
  private static HealthCounts scan(
      Table table, Snapshot snapshot, HealthCounts counts, PartitionFileCounts partitions) {
    partitions.clear();
    for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, table.io(), table.specs())) {
        for (DataFile file : reader) {
          counts.add(file, 1);
          partitions.add(table, counts, file, 1);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
      try (CloseableIterable<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (DeleteFile file : reader) {
          counts.add(file, 1);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    partitions.setFilled();
    counts.setUnmergeableFiles(
        partitions.unmergeableSmallFiles(), partitions.unmergeableMediumFiles());
    return counts;
  }

  /**
   * Snapshots Fusion's snapshot expiry would remove now: a dry run of the same expiry ({@code
   * retainLast(minCount)}, {@code expireOlderThan(mustOlderThan)}), so snapshots held by branches
   * and tags, and those their retention settings keep, are not counted. Runs on the loaded
   * metadata: no catalog call, no commit.
   */
  public static long countExpiredSnapshots(Table table, long mustOlderThan, int minCount) {
    Table loaded =
        table instanceof HasTableOperations
            ? new BaseTable(
                new StaticTableOperations(
                    ((HasTableOperations) table).operations().current(), table.io()),
                table.name())
            : table;
    try {
      return loaded
          .expireSnapshots()
          .retainLast(Math.max(minCount, 1))
          .expireOlderThan(mustOlderThan)
          .cleanExpiredFiles(false)
          .apply()
          .size();
    } catch (ValidationException e) {
      // gc.enabled=false: expiry cannot remove anything
      return 0;
    }
  }

  // the checks and score of these counts alone, as tests use it
  static TableHealth score(HealthCounts counts) {
    return score(counts, 0, 0, 0);
  }

  static TableHealth score(
      HealthCounts counts, long snapshotId, long checkedAt, long lastFullScanAt) {
    List<HealthCheckResult> checks =
        Arrays.stream(HealthCheckType.values())
            .map(check -> check.evaluate(counts))
            .collect(Collectors.toList());

    double addedLatency = checks.stream().mapToDouble(HealthCheckResult::addedLatency).sum();
    int score = (int) Math.round(100 / (1 + addedLatency));
    boolean anyCritical = checks.stream().anyMatch(c -> HealthStatus.CRITICAL.equals(c.status()));

    return new TableHealth(
        FORMULA_VERSION,
        score,
        HealthStatus.ofScore(score, anyCritical),
        snapshotId,
        checkedAt,
        checks,
        counts,
        lastFullScanAt);
  }
}

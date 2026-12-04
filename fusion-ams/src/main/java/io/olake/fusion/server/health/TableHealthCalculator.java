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
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.CloseableIterable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Works out a table's health at one snapshot: every live file is counted, whole table, whether
 * optimizing is on or off.
 *
 * <pre>
 * added(check) = the check's latency − 1         e.g. position 0.25, equality 0.75
 * latency      = 1 + Σ added(check)              1 + 0.25 + 0.75 = 2
 * score        = 100 ÷ latency                   100 ÷ 2 = 50
 * </pre>
 */
public class TableHealthCalculator {

  private TableHealthCalculator() {}

  /** Works out the table's health at {@code snapshot}: reads every manifest of it. */
  public static TableHealth calculate(
      Table table, Snapshot snapshot, OptimizingConfig config, long snapshotTtlMillis, long now) {
    long targetSize = config.getTargetSize();
    long fragmentSize = targetSize / config.getFragmentRatio();
    long minTargetSize = (long) (targetSize * config.getMinTargetSizeRatio());
    HealthCounts counts =
        scan(table, snapshot, new HealthCounts(targetSize, fragmentSize, minTargetSize));
    counts.setExpiredSnapshots(countExpiredSnapshots(table, snapshot, snapshotTtlMillis, now));

    TableHealth health = score(counts);
    health.setSnapshotId(snapshot.snapshotId());
    health.setCheckedAt(now);
    return health;
  }

  /** Counts every live file of the snapshot: reads all of its data and delete manifests. */
  static HealthCounts scan(Table table, Snapshot snapshot, HealthCounts counts) {
    for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, table.io(), table.specs())) {
        for (DataFile file : reader) {
          counts.add(file, 1);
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
    return counts;
  }

  /** Snapshots snapshot expiry would remove: older than the keep time, never the current one. */
  public static long countExpiredSnapshots(
      Table table, Snapshot snapshot, long snapshotTtlMillis, long now) {
    long expireBefore = now - snapshotTtlMillis;
    long count = 0;
    for (Snapshot s : table.snapshots()) {
      if (s.snapshotId() != snapshot.snapshotId() && s.timestampMillis() < expireBefore) {
        count++;
      }
    }
    return count;
  }

  static TableHealth score(HealthCounts counts) {
    List<HealthCheckResult> checks =
        Arrays.stream(HealthCheckType.values())
            .map(check -> check.evaluate(counts))
            .collect(Collectors.toList());

    double addedLatency = checks.stream().mapToDouble(HealthCheckResult::getAddedLatency).sum();
    int score = (int) Math.round(100 / (1 + addedLatency));
    boolean anyCritical =
        checks.stream().anyMatch(c -> HealthStatus.CRITICAL.equals(c.getStatus()));

    TableHealth health = new TableHealth();
    health.setScore(score);
    health.setStatus(HealthStatus.ofScore(score, anyCritical));
    health.setChecks(checks);
    health.setCounts(counts);
    return health;
  }
}

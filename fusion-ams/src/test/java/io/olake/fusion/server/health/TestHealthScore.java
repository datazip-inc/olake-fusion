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

import io.olake.fusion.server.dashboard.utils.HealthInfoUtil;
import io.olake.fusion.table.HealthCheckResult;
import io.olake.fusion.table.HealthCounts;
import io.olake.fusion.table.TableHealth;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/** The health score: each check's value, status and added latency, and the table's tier. */
public class TestHealthScore {

  private static final long MB = 1024L * 1024L;
  private static final long TARGET = 128 * MB;
  private static final long FRAGMENT = TARGET / 8;
  private static final long MIN_TARGET = (long) (TARGET * 0.75);
  private static final AtomicInteger PATHS = new AtomicInteger();

  private static HealthCounts counts() {
    return new HealthCounts(TARGET, FRAGMENT, MIN_TARGET);
  }

  private static void dataFiles(HealthCounts counts, int files, long size, long records) {
    for (int i = 0; i < files; i++) {
      counts.add(
          DataFiles.builder(PartitionSpec.unpartitioned())
              .withPath("/t/data-" + PATHS.incrementAndGet() + ".parquet")
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(size)
              .withRecordCount(records)
              .build(),
          1);
    }
    // one partition: the only small or medium file in it is lone, so not mergeable
    counts.setLoneFiles(
        counts.getFragmentFiles() == 1 ? 1 : 0, counts.getUndersizedFiles() == 1 ? 1 : 0);
  }

  private static void equalityDeletes(HealthCounts counts, int files, long records) {
    for (int i = 0; i < files; i++) {
      counts.add(
          FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
              .ofEqualityDeletes(1)
              .withPath("/t/eq-" + PATHS.incrementAndGet() + ".parquet")
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(1024)
              .withRecordCount(records)
              .build(),
          1);
    }
  }

  private static void positionDeletes(HealthCounts counts, int files, long records) {
    for (int i = 0; i < files; i++) {
      counts.add(
          FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
              .ofPositionDeletes()
              .withPath("/t/pos-" + PATHS.incrementAndGet() + ".parquet")
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(1024)
              .withRecordCount(records)
              .build(),
          1);
    }
  }

  private static HealthCheckResult check(TableHealth health, HealthCheckType type) {
    return health.getChecks().stream()
        .filter(c -> type.name().equals(c.getCheck()))
        .findFirst()
        .orElseThrow(AssertionError::new);
  }

  private static String reason(TableHealth health, HealthCheckType type) {
    return HealthInfoUtil.reason(check(health, type), health);
  }

  @Test
  public void aTableAtTargetSizeScores100() {
    HealthCounts counts = counts();
    dataFiles(counts, 10, TARGET, 1_000_000);
    TableHealth health = TableHealthCalculator.score(counts);
    Assert.assertEquals(100, health.getScore());
    Assert.assertEquals(HealthStatus.HEALTHY, health.getStatus());
    Assert.assertEquals(5, health.getChecks().size());
    for (HealthCheckResult check : health.getChecks()) {
      Assert.assertEquals(check.getCheck(), HealthStatus.OK, check.getStatus());
      Assert.assertEquals(check.getCheck(), 0, check.getAddedLatency(), 0);
    }
  }

  @Test
  public void anEmptyTableScores100() {
    TableHealth health = TableHealthCalculator.score(counts());
    Assert.assertEquals(100, health.getScore());
    Assert.assertEquals(HealthStatus.HEALTHY, health.getStatus());
  }

  @Test
  public void smallFiles() {
    // 100 files of 1 MB in one partition: all can be merged; 0.038 × 100 ÷ 1 file at target size
    HealthCounts counts = counts();
    dataFiles(counts, 100, MB, 1000);
    TableHealth health = TableHealthCalculator.score(counts);
    HealthCheckResult smallFiles = check(health, HealthCheckType.SMALL_FILES);
    Assert.assertEquals(1.0, smallFiles.getValue(), 1e-9);
    Assert.assertEquals(HealthStatus.CRITICAL, smallFiles.getStatus());
    Assert.assertEquals(0.038 * 100, smallFiles.getAddedLatency(), 1e-9);
    Assert.assertEquals(Math.round(100 / (1 + smallFiles.getAddedLatency())), health.getScore());
    Assert.assertEquals(HealthStatus.CRITICAL, health.getStatus());
  }

  @Test
  public void fragmentsReasonAsInTheSpec() {
    // 23 small files of 8 MB, the rest at target size, all in one partition: 23 can be merged
    HealthCounts counts = counts();
    dataFiles(counts, 23, 8 * MB, 1000);
    dataFiles(counts, 77, TARGET, 1000);
    TableHealth health = TableHealthCalculator.score(counts);
    Assert.assertEquals(
        HealthStatus.WARNING, check(health, HealthCheckType.SMALL_FILES).getStatus());
    Assert.assertEquals(
        "23% of data files are small files that can be merged (23 of 100 files; 23 files at 16 MB"
            + " or less in all); warning limit is 20%."
            + " Each one is a file every query has to open. Lite runs merge them.",
        reason(health, HealthCheckType.SMALL_FILES));
  }

  @Test
  public void mediumFilesHaveNoWarningLimit() {
    HealthCounts counts = counts();
    dataFiles(counts, 37, 64 * MB, 1000);
    dataFiles(counts, 63, TARGET, 1000);
    TableHealth health = TableHealthCalculator.score(counts);
    HealthCheckResult mediumFiles = check(health, HealthCheckType.MEDIUM_FILES);
    // 37 files of 64 MB in one partition: all can be merged
    Assert.assertEquals(0.37, mediumFiles.getValue(), 1e-9);
    Assert.assertEquals(HealthStatus.OK, mediumFiles.getStatus());
    Assert.assertNull(mediumFiles.getWarningLimit());
    Assert.assertEquals(
        "37% of data files are medium files that can be merged; under the 50% critical limit.",
        reason(health, HealthCheckType.MEDIUM_FILES));

    HealthCounts more = counts();
    // 90 files of 20 MB fit in 15 at target: 75 extra
    dataFiles(more, 90, 20 * MB, 1000);
    dataFiles(more, 10, TARGET, 1000);
    Assert.assertEquals(
        HealthStatus.CRITICAL,
        check(TableHealthCalculator.score(more), HealthCheckType.MEDIUM_FILES).getStatus());
  }

  @Test
  public void fileSizeBoundaries() {
    HealthCounts counts = counts();
    dataFiles(counts, 1, FRAGMENT, 1);
    dataFiles(counts, 1, FRAGMENT + 1, 1);
    dataFiles(counts, 1, MIN_TARGET, 1);
    dataFiles(counts, 1, MIN_TARGET + 1, 1);
    Assert.assertEquals("at fragment size or less", 1, counts.getFragmentFiles());
    Assert.assertEquals(
        "above fragment size, up to the minimum target", 2, counts.getUndersizedFiles());
    Assert.assertEquals(4, counts.getDataFiles());
    Assert.assertEquals(FRAGMENT, counts.getFragmentBytes());
  }

  @Test
  public void equalityDeletesByRows() {
    // 5% of rows deleted: 1.2 + 7.5 × 0.05 + 115 × 0.05² − 1 added
    HealthCounts counts = counts();
    dataFiles(counts, 10, TARGET, 100);
    equalityDeletes(counts, 1, 50);
    TableHealth health = TableHealthCalculator.score(counts);
    HealthCheckResult eq = check(health, HealthCheckType.EQUALITY_DELETES);
    Assert.assertEquals(0.05, eq.getValue(), 1e-9);
    Assert.assertEquals(HealthStatus.CRITICAL, eq.getStatus());
    Assert.assertEquals(0.2 + 7.5 * 0.05 + 115 * 0.05 * 0.05, eq.getAddedLatency(), 1e-9);
  }

  @Test
  public void equalityDeleteFilesDoNotSetTheStatus() {
    // many delete files but few rows deleted: the status follows the rows alone, so a history
    // point, which has only the value, gives the same tier
    HealthCounts counts = counts();
    dataFiles(counts, 20, TARGET, 1_000_000);
    equalityDeletes(counts, 8, 1);
    HealthCheckResult eq =
        check(TableHealthCalculator.score(counts), HealthCheckType.EQUALITY_DELETES);
    Assert.assertEquals(HealthStatus.OK, eq.getStatus());
  }

  @Test
  public void positionDeletes() {
    // 5% of rows: 0.6 × 0.05 added
    HealthCounts counts = counts();
    dataFiles(counts, 10, TARGET, 100);
    positionDeletes(counts, 2, 25);
    HealthCheckResult pos =
        check(TableHealthCalculator.score(counts), HealthCheckType.POSITION_DELETES);
    Assert.assertEquals(0.05, pos.getValue(), 1e-9);
    Assert.assertEquals(HealthStatus.WARNING, pos.getStatus());
    Assert.assertEquals(0.6 * 0.05, pos.getAddedLatency(), 1e-9);
  }

  @Test
  public void suggestedRunFixesTheCheckAddingTheMostQueryTime() {
    // clean: nothing to suggest
    HealthCounts counts = counts();
    dataFiles(counts, 10, TARGET, 100);
    Assert.assertNull(HealthInfoUtil.suggestedRun(TableHealthCalculator.score(counts)));

    // position deletes at Warning may be too spread out for a Medium run: a Full run
    positionDeletes(counts, 2, 25);
    Assert.assertEquals("FULL", HealthInfoUtil.suggestedRun(TableHealthCalculator.score(counts)));

    // equality deletes at Critical add far more: a Lite run
    equalityDeletes(counts, 1, 50);
    Assert.assertEquals("MINOR", HealthInfoUtil.suggestedRun(TableHealthCalculator.score(counts)));
  }

  @Test
  public void deletedRowsAreCappedAtAllRows() {
    HealthCounts counts = counts();
    dataFiles(counts, 1, TARGET, 10);
    positionDeletes(counts, 1, 50);
    Assert.assertEquals(
        1.0,
        check(TableHealthCalculator.score(counts), HealthCheckType.POSITION_DELETES).getValue(),
        0);
  }

  @Test
  public void snapshotBuildup() {
    double[][] cases = {
      // snapshots past the keep time, added latency, status rank
      {999, 999 / 200_000.0, 0}, {1000, 0.02, 1}, {3999, 0.02, 1}, {4000, 0.02, 2}, {8000, 0.04, 2}
    };
    for (double[] c : cases) {
      HealthCounts counts = counts();
      dataFiles(counts, 1, TARGET, 1);
      counts.setExpiredSnapshots((long) c[0]);
      HealthCheckResult check =
          check(TableHealthCalculator.score(counts), HealthCheckType.SNAPSHOT_BUILDUP);
      Assert.assertEquals((long) c[0] + " snapshots", c[1], check.getAddedLatency(), 1e-9);
      Assert.assertEquals(
          (long) c[0] + " snapshots", (int) c[2], HealthStatus.rank(check.getStatus()));
    }
  }

  @Test
  public void scoreIsHundredOverOnePlusAddedLatency() {
    HealthCounts counts = counts();
    dataFiles(counts, 50, 4 * MB, 1000);
    dataFiles(counts, 50, TARGET, 1000);
    equalityDeletes(counts, 1, 2000);
    positionDeletes(counts, 1, 500);
    counts.setExpiredSnapshots(1500);
    TableHealth health = TableHealthCalculator.score(counts);
    double added =
        health.getChecks().stream().mapToDouble(HealthCheckResult::getAddedLatency).sum();
    Assert.assertEquals(Math.round(100 / (1 + added)), health.getScore());
  }

  @Test
  public void aCriticalCheckCapsAHighScoreAtWarning() {
    // 4,500 old snapshots: snapshot buildup is Critical, but the added latency is small
    HealthCounts counts = counts();
    dataFiles(counts, 1, TARGET, 1000);
    counts.setExpiredSnapshots(4500);
    TableHealth health = TableHealthCalculator.score(counts);
    Assert.assertTrue(health.getScore() >= 80);
    Assert.assertEquals(
        HealthStatus.CRITICAL, check(health, HealthCheckType.SNAPSHOT_BUILDUP).getStatus());
    Assert.assertEquals(HealthStatus.WARNING, health.getStatus());
  }

  @Test
  public void statusReasonPerTier() {
    Assert.assertEquals("Not checked yet.", HealthInfoUtil.statusReason(null));

    HealthCounts clean = counts();
    dataFiles(clean, 10, TARGET, 100);
    Assert.assertEquals(
        "Score 100 is 80 or more. No problems found.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(clean)));

    // position deletes at 5%: Warning check, 0.03 added
    HealthCounts positions = counts();
    dataFiles(positions, 10, TARGET, 100);
    positionDeletes(positions, 2, 25);
    Assert.assertEquals(
        "Score 97 is 80 or more. Position deletes need attention.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(positions)));

    HealthCounts snapshots = counts();
    dataFiles(snapshots, 1, TARGET, 1);
    snapshots.setExpiredSnapshots(1500);
    Assert.assertEquals(
        "Score 98 is 80 or more. Snapshot buildup needs attention.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(snapshots)));

    // one tiny file: nothing to merge, so not a problem
    HealthCounts tiny = counts();
    dataFiles(tiny, 1, MB, 1000);
    Assert.assertEquals(
        "Score 100 is 80 or more. No problems found.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(tiny)));

    // snapshot buildup Critical, score still 80 or more
    HealthCounts critical = counts();
    dataFiles(critical, 1, TARGET, 1);
    critical.setExpiredSnapshots(4500);
    Assert.assertEquals(
        "Score 98 is 80 or more, but snapshot buildup is critical, so the table is not Healthy.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(critical)));

    // equality deletes at 5%: 0.8625 added
    HealthCounts equality = counts();
    dataFiles(equality, 10, TARGET, 100);
    equalityDeletes(equality, 1, 50);
    Assert.assertEquals(
        "Score 54 is between 50 and 79. Equality deletes add the most query time.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(equality)));

    HealthCounts smallFiles = counts();
    dataFiles(smallFiles, 100, MB, 1000);
    Assert.assertEquals(
        "Score 21 is below 50. Small files add the most query time.",
        HealthInfoUtil.statusReason(TableHealthCalculator.score(smallFiles)));

    // equality deletes at 0.9% and position deletes at 1.9%: each under its limit, score below 80
    HealthCounts belowLimits = counts();
    dataFiles(belowLimits, 10, TARGET, 100);
    equalityDeletes(belowLimits, 1, 9);
    positionDeletes(belowLimits, 1, 19);
    TableHealth spread = TableHealthCalculator.score(belowLimits);
    Assert.assertTrue(spread.getChecks().stream().allMatch(c -> "OK".equals(c.getStatus())));
    Assert.assertEquals(
        "Score 78 is between 50 and 79. Equality deletes add the most query time; no single check"
            + " is past its limit.",
        HealthInfoUtil.statusReason(spread));
  }

  @Test
  public void tiers() {
    Assert.assertEquals(HealthStatus.HEALTHY, HealthStatus.ofScore(100, false));
    Assert.assertEquals(HealthStatus.HEALTHY, HealthStatus.ofScore(80, false));
    Assert.assertEquals(HealthStatus.WARNING, HealthStatus.ofScore(80, true));
    Assert.assertEquals(HealthStatus.WARNING, HealthStatus.ofScore(79, false));
    Assert.assertEquals(HealthStatus.WARNING, HealthStatus.ofScore(50, false));
    Assert.assertEquals(HealthStatus.CRITICAL, HealthStatus.ofScore(49, false));
    Assert.assertEquals(HealthStatus.NOT_DETERMINED, HealthStatus.of(null));

    Assert.assertEquals(HealthStatus.OK, HealthStatus.ofValue(0.19, 0.20, 0.50));
    Assert.assertEquals(HealthStatus.WARNING, HealthStatus.ofValue(0.20, 0.20, 0.50));
    Assert.assertEquals(HealthStatus.CRITICAL, HealthStatus.ofValue(0.50, 0.20, 0.50));
    Assert.assertEquals(HealthStatus.OK, HealthStatus.ofValue(0.49, null, 0.50));
  }

  @Test
  public void everyCheckHasAReason() {
    HealthCounts counts = counts();
    // 20 files of 100 rows; 60 rows (3%) deleted by one equality delete file
    dataFiles(counts, 20, MB, 100);
    equalityDeletes(counts, 1, 60);
    positionDeletes(counts, 1, 10);
    counts.setExpiredSnapshots(1200);
    TableHealth health = TableHealthCalculator.score(counts);
    for (HealthCheckType type : HealthCheckType.values()) {
      String reason = reason(health, type);
      Assert.assertFalse(type.name(), reason.isEmpty());
      Assert.assertTrue(type + ": " + reason, reason.endsWith("."));
    }
    Assert.assertEquals(
        "Equality deletes are 3% of rows (1 files), all global: every data file has to read them;"
            + " warning limit is 1%. Every query has to match"
            + " rows against the deleted keys. Lite runs turn them into position deletes, which"
            + " cost far less.",
        reason(health, HealthCheckType.EQUALITY_DELETES));
  }

  @Test
  public void countsAddAndRemove() {
    HealthCounts counts = counts();
    dataFiles(counts, 3, MB, 10);
    HealthCounts copy = counts.copy();
    counts.add(
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath("/t/removed.parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(MB)
            .withRecordCount(10)
            .build(),
        -1);
    Assert.assertEquals(2, counts.getDataFiles());
    Assert.assertEquals(2, counts.getFragmentFiles());
    Assert.assertEquals(20, counts.getRecords());
    Assert.assertEquals("the copy is independent", 3, copy.getDataFiles());
    Assert.assertFalse(counts.anyNegative());

    HealthCounts empty = counts();
    positionDeletes(empty, 1, 1);
    empty.add(
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath("/t/gone.parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(1024)
            .withRecordCount(1)
            .build(),
        -1);
    empty.add(
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath("/t/gone-twice.parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(1024)
            .withRecordCount(1)
            .build(),
        -1);
    Assert.assertTrue(empty.anyNegative());

    Assert.assertTrue(counts().sameSizes(counts()));
    Assert.assertFalse(counts().sameSizes(new HealthCounts(TARGET * 2, FRAGMENT, MIN_TARGET)));
  }

  @Test
  public void withCheckedAtOnlyMovesCheckedAt() {
    HealthCounts counts = counts();
    dataFiles(counts, 2, TARGET, 10);
    TableHealth health = TableHealthCalculator.score(counts);
    health.setSnapshotId(42L);
    health.setCheckedAt(1000L);
    health.setLastFullScanAt(500L);

    TableHealth confirmed = health.withCheckedAt(2000L);
    Assert.assertEquals(2000L, confirmed.getCheckedAt());
    Assert.assertEquals(1000L, health.getCheckedAt());
    Assert.assertEquals(health.getScore(), confirmed.getScore());
    Assert.assertEquals(health.getStatus(), confirmed.getStatus());
    Assert.assertEquals(42L, confirmed.getSnapshotId());
    Assert.assertEquals(500L, confirmed.getLastFullScanAt());
    Assert.assertSame(health.getChecks(), confirmed.getChecks());
    Assert.assertSame(health.getCounts(), confirmed.getCounts());
  }
}

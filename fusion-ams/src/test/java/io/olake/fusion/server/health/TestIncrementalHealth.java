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

import io.olake.fusion.BasicTableTestHelper;
import io.olake.fusion.config.OptimizingConfig;
import io.olake.fusion.io.DataTestHelpers;
import io.olake.fusion.server.table.TableConfigurations;
import io.olake.fusion.table.HealthCounts;
import io.olake.fusion.table.TableHealth;
import org.apache.amoro.shade.guava32.com.google.common.collect.Iterables;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Incremental health: counts carried forward from the files each new snapshot added and removed
 * must equal a full scan, and a full scan must run whenever they cannot be carried forward. Files
 * per partition are kept between checks, so unmergeable files are exact at each one.
 */
public class TestIncrementalHealth {

  private static final long TTL = TimeUnit.DAYS.toMillis(5);

  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private Table table;
  private OptimizingConfig config;
  // as the executor keeps them between checks
  private PartitionFileCounts partitions = new PartitionFileCounts();

  @Before
  public void createTable() throws IOException {
    BasicTableTestHelper helper = new BasicTableTestHelper(false, false);
    table =
        new HadoopTables(new Configuration())
            .create(
                helper.tableSchema(),
                helper.partitionSpec(),
                Map.of("format-version", "2"),
                temp.newFolder().getPath());
    config = TableConfigurations.parseOptimizingConfig(Map.of());
  }

  private List<DataFile> append(int first, int rows) {
    List<Record> records =
        IntStream.range(first, first + rows)
            .mapToObj(id -> DataTestHelpers.createRecord(id, "n" + id, 0L, "2022-01-01T12:00:00"))
            .collect(Collectors.toList());
    return DataTestHelpers.writeAndCommitDataFiles(table, records);
  }

  private TableHealth calculate(TableHealth previous) {
    table.refresh();
    return calculate(previous, table.currentSnapshot());
  }

  /** A full scan of the current snapshot, apart from the counts kept between checks. */
  private TableHealth fullScan() {
    PartitionFileCounts kept = partitions;
    partitions = new PartitionFileCounts();
    try {
      return calculate(null);
    } finally {
      partitions = kept;
    }
  }

  private TableHealth calculate(TableHealth previous, Snapshot snapshot) {
    long now = System.currentTimeMillis();
    return TableHealthCalculator.calculate(
        table,
        snapshot,
        config,
        now - TTL,
        1,
        now,
        previous,
        snapshot.snapshotId() == table.currentSnapshot().snapshotId(),
        partitions);
  }

  private static void assertSameCounts(HealthCounts expected, HealthCounts actual) {
    Assert.assertEquals("dataFiles", expected.getDataFiles(), actual.getDataFiles());
    Assert.assertEquals("dataSize", expected.getDataSize(), actual.getDataSize());
    Assert.assertEquals("records", expected.getRecords(), actual.getRecords());
    Assert.assertEquals("smallFiles", expected.getSmallFiles(), actual.getSmallFiles());
    Assert.assertEquals("mediumFiles", expected.getMediumFiles(), actual.getMediumFiles());
    Assert.assertEquals(
        "unmergeableSmallFiles",
        expected.getUnmergeableSmallFiles(),
        actual.getUnmergeableSmallFiles());
    Assert.assertEquals(
        "unmergeableMediumFiles",
        expected.getUnmergeableMediumFiles(),
        actual.getUnmergeableMediumFiles());
    Assert.assertEquals(
        "equalityDeleteFiles", expected.getEqualityDeleteFiles(), actual.getEqualityDeleteFiles());
    Assert.assertEquals(
        "positionDeleteFiles", expected.getPositionDeleteFiles(), actual.getPositionDeleteFiles());
    Assert.assertEquals(
        "positionDeleteRecords",
        expected.getPositionDeleteRecords(),
        actual.getPositionDeleteRecords());
    Assert.assertEquals(
        "expiredSnapshots", expected.getExpiredSnapshots(), actual.getExpiredSnapshots());
  }

  /** The incremental result, checked against a full scan of the same snapshot. */
  private TableHealth incrementalMatchesFullScan(TableHealth previous) {
    previous = fullScanAt(previous, previous.lastFullScanAt() - 1);
    TableHealth incremental = calculate(previous);
    Assert.assertEquals(
        "carried forward from the last full scan",
        previous.lastFullScanAt(),
        incremental.lastFullScanAt());
    assertSameCounts(fullScan().counts(), incremental.counts());
    return incremental;
  }

  private static void assertUnmergeable(long expected, TableHealth health) {
    Assert.assertEquals(
        "unmergeableSmallFiles", expected, health.counts().getUnmergeableSmallFiles());
  }

  private List<Snapshot> snapshotsToCheck(TableHealth previous) {
    table.refresh();
    return TableHealthCalculator.snapshotsToCheck(table, table.currentSnapshot(), config, previous);
  }

  @Test
  public void everySnapshotSinceTheLastCheckIsChecked() {
    append(0, 5);
    TableHealth first = calculate(null);
    for (int i = 1; i <= 4; i++) {
      append(i * 100, 5);
    }

    List<Snapshot> toCheck = snapshotsToCheck(first);
    Assert.assertEquals(4, toCheck.size());
    TableHealth health = first;
    for (int i = 0; i < toCheck.size(); i++) {
      health = calculate(health, toCheck.get(i));
      Assert.assertEquals(toCheck.get(i).snapshotId(), health.snapshotId());
      Assert.assertEquals("one more file each", i + 2, health.counts().getDataFiles());
      Assert.assertEquals("no full scan", first.lastFullScanAt(), health.lastFullScanAt());
    }
    Assert.assertEquals(table.currentSnapshot().snapshotId(), health.snapshotId());
    TableHealth full = calculate(null);
    assertSameCounts(full.counts(), health.counts());

    Assert.assertEquals("nothing new: the current one", 1, snapshotsToCheck(full).size());
    Assert.assertEquals("first check: the current one", 1, snapshotsToCheck(null).size());
  }

  @Test
  public void theDailyFullScanIsDoneOnlyAtTheLatestSnapshot() {
    append(0, 5);
    TableHealth first = calculate(null);
    long dayAgo = System.currentTimeMillis() - TableHealthCalculator.FULL_SCAN_INTERVAL_MS;
    TableHealth health = fullScanAt(first, dayAgo);
    for (int i = 1; i <= 5; i++) {
      append(i * 100, 5);
    }

    List<Snapshot> toCheck = snapshotsToCheck(health);
    Assert.assertEquals("every new snapshot gets a point", 5, toCheck.size());
    for (Snapshot snapshot : toCheck.subList(0, 4)) {
      health = calculate(health, snapshot);
      Assert.assertEquals("no full scan yet", dayAgo, health.lastFullScanAt());
    }
    health = calculate(health, toCheck.get(4));
    Assert.assertTrue("full scan at the latest", health.lastFullScanAt() > dayAgo);
    Assert.assertEquals(6, health.counts().getDataFiles());
  }

  // one file of tiny rows in the day partition
  private List<DataFile> appendDay(int first, int rows, int day) {
    String time = String.format("2022-01-%02dT12:00:00", day);
    List<Record> records =
        IntStream.range(first, first + rows)
            .mapToObj(id -> DataTestHelpers.createRecord(id, "n" + id, 0L, time))
            .collect(Collectors.toList());
    return DataTestHelpers.writeAndCommitDataFiles(table, records);
  }

  @Test
  public void unmergeableFilesAreExactAtEveryCheck() throws IOException {
    createDayTable();
    // one small file in each of 5 day partitions: nothing to merge
    for (int day = 1; day <= 5; day++) {
      appendDay(day * 100, 5, day);
    }
    TableHealth health = calculate(null);
    Assert.assertEquals(5, health.counts().getSmallFiles());
    assertUnmergeable(5, health);
    Assert.assertEquals("a lone file per partition", 0, health.counts().mergeableSmallFiles());
    Assert.assertEquals(
        "OK",
        health.checks().stream()
            .filter(c -> "SMALL_FILES".equals(c.check()))
            .findFirst()
            .get()
            .status());

    // a second file joins day 2's lone one
    appendDay(1000, 5, 2);
    health = incrementalMatchesFullScan(health);
    assertUnmergeable(4, health);

    // the first files of 2 new days
    List<DataFile> day9 = new java.util.ArrayList<>(appendDay(2000, 5, 9));
    appendDay(2500, 5, 10);
    health = incrementalMatchesFullScan(health);
    assertUnmergeable(6, health);

    // two more in day 9, then all three merged into one
    day9.addAll(appendDay(2100, 5, 9));
    day9.addAll(appendDay(2200, 5, 9));
    health = incrementalMatchesFullScan(health);
    assertUnmergeable(5, health);
    table
        .newRewrite()
        .rewriteFiles(Set.copyOf(day9), Set.copyOf(appendFilesOnly(3000, 15, 9)))
        .commit();
    health = incrementalMatchesFullScan(health);
    assertUnmergeable(6, health);
    Assert.assertEquals("day 2's", 2, health.counts().mergeableSmallFiles());
  }

  @Test
  public void deletingFilesUpdatesTheirPartitions() throws IOException {
    createDayTable();
    List<DataFile> files = new java.util.ArrayList<>();
    for (int day = 1; day <= 3; day++) {
      files.addAll(appendDay(day * 100, 5, day));
    }
    appendDay(1000, 5, 3);
    TableHealth health = calculate(null);
    assertUnmergeable(2, health);

    // day 1 loses its only file, day 3 one of its two
    table.newDelete().deleteFile(files.get(0)).deleteFile(files.get(2)).commit();
    health = incrementalMatchesFullScan(health);
    assertUnmergeable(2, health);

    // and day 1 gets a first file again
    appendDay(2000, 5, 1);
    health = incrementalMatchesFullScan(health);
    assertUnmergeable(3, health);
  }

  @Test
  public void afterARestartTheFirstNewSnapshotGetsTheFullScan() throws IOException {
    createDayTable();
    appendDay(0, 5, 1);
    TableHealth stored = calculate(null);
    long before = stored.lastFullScanAt() - 1;
    stored = fullScanAt(stored, before);
    appendDay(100, 5, 1);
    appendDay(200, 5, 2);

    // the stored health is still there, the files per partition are not
    partitions = new PartitionFileCounts();
    List<Snapshot> toCheck = snapshotsToCheck(stored);
    Assert.assertEquals("every new snapshot still gets a point", 2, toCheck.size());
    TableHealth first = calculate(stored, toCheck.get(0));
    Assert.assertTrue("a full scan", first.lastFullScanAt() > before);
    Assert.assertEquals("of that snapshot", 2, first.counts().getDataFiles());
    assertUnmergeable(0, first);

    first = fullScanAt(first, before);
    TableHealth second = calculate(first, toCheck.get(1));
    Assert.assertEquals("no second full scan", before, second.lastFullScanAt());
    assertSameCounts(fullScan().counts(), second.counts());
    assertUnmergeable(1, second);
  }

  @Test
  public void aManifestRewriteChangesNoCounts() {
    append(0, 5);
    append(100, 5);
    TableHealth health = calculate(null);
    table.rewriteManifests().clusterBy(file -> 0).commit();
    incrementalMatchesFullScan(health);
  }

  private void createDayTable() throws IOException {
    table =
        new HadoopTables(new Configuration())
            .create(
                BasicTableTestHelper.TABLE_SCHEMA,
                BasicTableTestHelper.SPEC,
                Map.of("format-version", "2"),
                temp.newFolder().getPath());
  }

  // a data file for day, written but not committed
  private List<DataFile> appendFilesOnly(int first, int rows, int day) {
    String time = String.format("2022-01-%02dT12:00:00", day);
    List<Record> records =
        IntStream.range(first, first + rows)
            .mapToObj(id -> DataTestHelpers.createRecord(id, "n" + id, 0L, time))
            .collect(Collectors.toList());
    return DataTestHelpers.writeDataFiles(table, records);
  }

  @Test
  public void snapshotBuildupCountsWhatExpiryWouldRemove() {
    for (int i = 0; i < 6; i++) {
      append(i * 10, 10);
    }
    table.refresh();
    List<Long> ids = new java.util.ArrayList<>();
    table.snapshots().forEach(s -> ids.add(s.snapshotId()));
    // a tag holds the second snapshot; the newest 2 are kept by keep.min-count
    table.manageSnapshots().createTag("keep", ids.get(1)).commit();
    table.refresh();
    long olderThan = System.currentTimeMillis() + 1;

    long counted = TableHealthCalculator.countExpiredSnapshots(table, olderThan, 2);
    Assert.assertEquals("6 snapshots − 2 newest − 1 tagged", 3, counted);

    int before = Iterables.size(table.snapshots());
    table
        .expireSnapshots()
        .retainLast(2)
        .expireOlderThan(olderThan)
        .cleanExpiredFiles(false)
        .commit();
    table.refresh();
    Assert.assertEquals(
        "the same snapshots expiry removes", counted, before - Iterables.size(table.snapshots()));
    Assert.assertEquals(0, TableHealthCalculator.countExpiredSnapshots(table, olderThan, 2));
  }

  @Test
  public void appendsDeletesAndRewritesMatchAFullScan() {
    List<DataFile> first = append(0, 10);
    TableHealth health = calculate(null);
    Assert.assertEquals(1, health.counts().getDataFiles());

    // appends
    List<DataFile> second = append(10, 20);
    append(30, 30);
    health = incrementalMatchesFullScan(health);
    Assert.assertEquals(3, health.counts().getDataFiles());

    // position deletes
    List<DeleteFile> deletes =
        DataTestHelpers.writePosDeletes(table, second.get(0), List.of(0L, 1L));
    RowDelta delta = table.newRowDelta();
    deletes.forEach(delta::addDeletes);
    delta.commit();
    health = incrementalMatchesFullScan(health);
    Assert.assertEquals(1, health.counts().getPositionDeleteFiles());

    // a rewrite that folds the deletes in
    List<Record> merged =
        IntStream.range(0, 30)
            .filter(id -> id != 10 && id != 11)
            .mapToObj(id -> DataTestHelpers.createRecord(id, "n" + id, 0L, "2022-01-01T12:00:00"))
            .collect(Collectors.toList());
    List<DataFile> rewritten = DataTestHelpers.writeDataFiles(table, merged);
    table.refresh();
    table
        .newRewrite()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .rewriteFiles(
            Set.of(first.get(0), second.get(0)),
            Set.copyOf(deletes),
            Set.copyOf(rewritten),
            Set.of())
        .commit();
    health = incrementalMatchesFullScan(health);
    Assert.assertEquals(2, health.counts().getDataFiles());
    Assert.assertEquals(0, health.counts().getPositionDeleteFiles());

    // a delete of a whole file
    table.newDelete().deleteFile(rewritten.get(0)).commit();
    health = incrementalMatchesFullScan(health);
    Assert.assertEquals(1, health.counts().getDataFiles());
    Assert.assertEquals(30, health.counts().getRecords());
  }

  @Test
  public void sameSnapshotIsAnEmptyPath() {
    append(0, 10);
    TableHealth health = calculate(null);
    List<Snapshot> path =
        TableHealthCalculator.incrementalPath(
            table, table.currentSnapshot(), health, fresh(), System.currentTimeMillis());
    Assert.assertNotNull(path);
    Assert.assertTrue(path.isEmpty());
  }

  @Test
  public void newSnapshotsNewestFirst() {
    append(0, 10);
    TableHealth health = calculate(null);
    append(10, 10);
    long middle = table.currentSnapshot().snapshotId();
    append(20, 10);
    List<Snapshot> path =
        TableHealthCalculator.incrementalPath(
            table, table.currentSnapshot(), health, fresh(), System.currentTimeMillis());
    Assert.assertEquals(2, path.size());
    Assert.assertEquals(table.currentSnapshot().snapshotId(), path.get(0).snapshotId());
    Assert.assertEquals(middle, path.get(1).snapshotId());
  }

  @Test
  public void fullScanWithoutAPreviousResult() {
    append(0, 10);
    Assert.assertNull(
        TableHealthCalculator.incrementalPath(
            table, table.currentSnapshot(), null, fresh(), System.currentTimeMillis()));
  }

  @Test
  public void fullScanWhenASizeSettingChanged() {
    append(0, 10);
    TableHealth health = calculate(null);
    append(10, 10);
    HealthCounts otherSizes =
        new HealthCounts(
            config.getTargetSize() * 2, fresh().getFragmentSize(), fresh().getMinTargetSize());
    Assert.assertNull(
        TableHealthCalculator.incrementalPath(
            table, table.currentSnapshot(), health, otherSizes, System.currentTimeMillis()));
  }

  @Test
  public void fullScanOnceADay() {
    append(0, 10);
    TableHealth health = calculate(null);
    append(10, 10);
    long now = System.currentTimeMillis();
    Assert.assertNull(
        TableHealthCalculator.incrementalPath(
            table,
            table.currentSnapshot(),
            fullScanAt(health, now - TableHealthCalculator.FULL_SCAN_INTERVAL_MS),
            fresh(),
            now));

    Assert.assertNotNull(
        TableHealthCalculator.incrementalPath(
            table,
            table.currentSnapshot(),
            fullScanAt(health, now - TableHealthCalculator.FULL_SCAN_INTERVAL_MS + 60_000),
            fresh(),
            now));
  }

  private static TableHealth fullScanAt(TableHealth health, long lastFullScanAt) {
    return new TableHealth(
        health.formulaVersion(),
        health.score(),
        health.status(),
        health.snapshotId(),
        health.checkedAt(),
        health.checks(),
        health.counts(),
        lastFullScanAt);
  }

  @Test
  public void fullScanAfterARollback() {
    append(0, 10);
    long base = table.currentSnapshot().snapshotId();
    append(10, 10);
    TableHealth health = calculate(null);
    // back to the first snapshot, then a new commit on top of it: the checked one is not an
    // ancestor any more
    table.manageSnapshots().rollbackTo(base).commit();
    append(20, 10);
    table.refresh();
    Assert.assertNull(
        TableHealthCalculator.incrementalPath(
            table, table.currentSnapshot(), health, fresh(), System.currentTimeMillis()));

    TableHealth after = calculate(health);
    assertSameCounts(calculate(null).counts(), after.counts());
    Assert.assertEquals(2, after.counts().getDataFiles());
  }

  private HealthCounts fresh() {
    long target = config.getTargetSize();
    return new HealthCounts(
        target,
        target / config.getFragmentRatio(),
        (long) (target * config.getMinTargetSizeRatio()));
  }
}

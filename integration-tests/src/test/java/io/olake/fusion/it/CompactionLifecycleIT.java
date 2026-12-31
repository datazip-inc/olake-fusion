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

package io.olake.fusion.it;

import static io.olake.fusion.it.Contract.OptimizingType.FULL;
import static io.olake.fusion.it.Contract.OptimizingType.MAJOR;
import static io.olake.fusion.it.Contract.OptimizingType.MINOR;
import static io.olake.fusion.it.Contract.ProcessStatus.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.olake.fusion.it.Contract.TableProps;
import io.olake.fusion.it.harness.SparkTable.FileInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One OLake-written table through the three compaction types, in the order a user's crons run them:
 * MINOR turns the equality deletes OLake wrote into position deletes, MAJOR merges those position
 * deletes into the data files, and a FULL on the ingested snapshot (reached again by rolling the
 * table back) clears the equality deletes in one step.
 *
 * <p>The steps share one table on purpose: MAJOR is only given position deletes to merge by the
 * MINOR before it, and the FULL needs the equality deletes that MINOR already converted, which is
 * why it time travels back to the snapshot OLake left. The steps therefore run in order, one at a
 * time: the class is tagged {@code serial}, and the serial lane runs a class's methods in one
 * thread. Classes there run concurrently, so a subclass on another catalog runs alongside this one;
 * each class has its own instance, and with it its own tables.
 *
 * <p>Two more tables go through the same three types after it: a partitioned one with global and
 * partition-scoped equality deletes, and one of small files, fragments and undersized files. Each
 * step checks that the files the planner must rewrite for its type are gone.
 */
@ExtendWith(Report.class)
@Tag("serial")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CompactionLifecycleIT extends ItBase {
  /** OLake's partition setting for {@link #partitioned}: one partition per region. */
  private static final String BY_REGION = "/{region,identity}";

  /**
   * Seed rows the global equality delete removes: one per region, and outside the ids a CDC round
   * updates or deletes.
   */
  private static final List<Long> GLOBALLY_DELETED = List.of(61L, 62L, 63L);

  /** The table every step works on, created by the first one. */
  private TestTable table;

  /** The snapshot OLake ingested: the last one before any compaction, equality deletes and all. */
  private String ingested;

  /** The partitioned table of the partition steps, created by the first of them. */
  private TestTable partitioned;

  /** The small-file table of the file size steps, created by the first of them. */
  private TestTable smallFiles;

  /** The run's report keys its evidence by test, and all three steps drive the same table. */
  @BeforeEach
  void reportTable() {
    if (table != null) {
      table.report();
    }
  }

  /**
   * OLake writes an equality delete for a CDC round. A MINOR converts it to position deletes: no
   * equality delete is left, position deletes are, and every data file keeps its path, because
   * Fusion converts the deletes of a segment file instead of rewriting the file, and leaves a
   * segment file without deletes (the CDC round's) alone.
   */
  @Test
  @Order(1)
  void minorConvertsEqualityDeletesToPositionDeletes() {
    table = TestTable.create("lifecycle", catalog());
    table.cdc();
    // Every data file must be a segment file for the conversion to be the planned work.
    useSegmentSizedFiles(table);
    requireEqualityDeletes(table, 1);
    ingested = table.currentSnapshotId();
    Set<String> dataFiles = dataFilePaths(table);

    assertProcess(optimize(table, MINOR), MINOR, SUCCESS);

    assertNoEqualityDeletes(table);
    assertTrue(
        positionDeletes(table) > 0,
        "the equality deletes became position deletes: " + table.files());
    assertKept(table, dataFiles, "data files (a MINOR converts their deletes)");
    assertRows(table);
  }

  /**
   * A MAJOR merges the position deletes the MINOR left into the data files: no delete is left. The
   * seed data file, with more than {@code self-optimizing.major.trigger.duplicate-ratio} of its
   * rows deleted, is rewritten; the CDC round's data file, well-sized and without deletes, is left
   * alone.
   */
  @Test
  @Order(2)
  void majorMergesPositionDeletesIntoTheDataFiles() {
    assertNotNull(table, "the MINOR step must run first");
    Map<String, Long> deleted = table.positionDeletedRows();
    if (deleted.isEmpty()) {
      fail("setup error: the MINOR step must leave position deletes to merge: " + table.files());
    }
    for (FileInfo file : table.files()) {
      Long rows = deleted.get(file.path());
      if (rows != null && rows <= file.records() * TableProps.DEFAULT_DUPLICATE_RATIO) {
        fail("setup error: " + rows + " deleted rows are not above the duplicate ratio of " + file);
      }
    }
    Set<String> clean = dataFilePaths(table);
    clean.removeAll(deleted.keySet());
    if (clean.isEmpty()) {
      fail("setup error: expected a data file without deletes: " + table.files());
    }

    assertProcess(optimize(table, MAJOR), MAJOR, SUCCESS);

    assertNoDeleteFiles(table);
    assertRewritten(table, deleted.keySet(), "data files with position deletes");
    assertKept(table, clean, "well-sized data files without deletes");
    assertRows(table);
  }

  /**
   * A FULL clears the equality deletes on its own, without a MINOR and a MAJOR before it: the table
   * is rolled back to the snapshot OLake ingested, where they are still there, and the FULL leaves
   * no delete file at all. It rewrites every data file ({@code self-optimizing.full.rewrite-all-
   * files}), the CDC round's too, which is well-sized and has no deletes.
   */
  @Test
  @Order(3)
  void fullClearsTheEqualityDeletesOfTheIngestedSnapshot() {
    assertNotNull(ingested, "the MINOR step must run first");
    table.rollbackTo(ingested);
    requireEqualityDeletes(table, 1);
    Set<String> dataFiles = dataFilePaths(table);

    assertProcess(optimize(table, FULL), FULL, SUCCESS);

    assertNoDeleteFiles(table);
    assertRewritten(table, dataFiles, "data files");
    assertRows(table);
  }

  /**
   * A partitioned table holds partition-scoped equality deletes (OLake's) and a global one (of no
   * partition, added through Spark). Its data files are all fragments, so a MINOR rewrites them and
   * applies both kinds: no equality delete is left, every fragment was rewritten, the globally
   * deleted rows stay deleted in every partition, and there are no more data files than before.
   */
  @Test
  @Order(4)
  void minorClearsGlobalAndPartitionEqualityDeletes() {
    partitioned = TestTable.create("lifecycle_part", catalog(), BY_REGION);
    partitioned.cdc();
    partitioned.load();
    partitioned.load();
    partitioned.addGlobalEqualityDeletes(GLOBALLY_DELETED);
    requireGlobalAndPartitionEqualityDeletes(partitioned);
    useFragmentSizedFiles(partitioned);
    Set<String> fragments = requireFragments(partitioned, 1);
    long before = dataFiles(partitioned);

    assertProcess(optimize(partitioned, MINOR), MINOR, SUCCESS);

    assertEquals(0, globalEqualityDeletes(partitioned), "global equality deletes");
    assertEquals(0, partitionEqualityDeletes(partitioned), "partition equality deletes");
    assertRows(partitioned);
    assertRewritten(partitioned, fragments, "fragments");
    assertDataFilesAtMost(partitioned, before);
  }

  /** A MAJOR on the partitioned table, after another CDC round: no equality delete is left. */
  @Test
  @Order(5)
  void majorOnAPartitionedTableClearsEqualityDeletes() {
    assertNotNull(partitioned, "the partitioned MINOR step must run first");
    partitioned.report();
    partitioned.cdc();
    requireEqualityDeletes(partitioned, 1);
    Set<String> fragments = requireFragments(partitioned, 1);
    long before = dataFiles(partitioned);

    assertProcess(optimize(partitioned, MAJOR), MAJOR, SUCCESS);

    assertNoEqualityDeletes(partitioned);
    assertRows(partitioned);
    assertRewritten(partitioned, fragments, "fragments");
    assertDataFilesAtMost(partitioned, before);
  }

  /**
   * A FULL on the partitioned table, after another CDC round: no delete file is left, every data
   * file was rewritten, and each partition holds at most one file below the minimum target size.
   */
  @Test
  @Order(6)
  void fullOnAPartitionedTableClearsEveryDelete() {
    assertNotNull(partitioned, "the partitioned MINOR step must run first");
    partitioned.report();
    partitioned.cdc();
    requireEqualityDeletes(partitioned, 1);
    requireFragments(partitioned, 1);
    Set<String> dataFiles = dataFilePaths(partitioned);
    long before = dataFiles.size();

    assertProcess(optimize(partitioned, FULL), FULL, SUCCESS);

    assertNoDeleteFiles(partitioned);
    assertRows(partitioned);
    assertRewritten(partitioned, dataFiles, "data files");
    assertDataFilesAtMost(partitioned, before);
    assertAtMostOneUndersizedPerPartition(partitioned);
  }

  /** Lite: a MINOR merges the fragments of several OLake syncs; every one of them is rewritten. */
  @Test
  @Order(7)
  void minorMergesFragments() {
    smallFiles = TestTable.create("lifecycle_size", catalog());
    smallFiles.load();
    smallFiles.load();
    smallFiles.load();
    useFragmentSizedFiles(smallFiles);
    Set<String> fragments = requireFragments(smallFiles, 2);
    long before = dataFiles(smallFiles);

    assertProcess(optimize(smallFiles, MINOR), MINOR, SUCCESS);

    assertRewritten(smallFiles, fragments, "fragments");
    assertDataFilesAtMost(smallFiles, before);
    assertRows(smallFiles);
  }

  /**
   * Medium: two new files beside the one the MINOR left, and a target size of that file's size, so
   * it is well-sized and the two new ones, a third of it each, are undersized. A MAJOR merges the
   * undersized files, which it does only when there are two or more of them, and leaves the
   * well-sized file alone.
   */
  @Test
  @Order(8)
  void majorMergesUndersizedFilesAndKeepsWellSizedOnes() {
    assertNotNull(smallFiles, "the MINOR fragment step must run first");
    smallFiles.report();
    long wellSized = largestDataFile(smallFiles);
    smallFiles.load();
    smallFiles.load();
    smallFiles.setTargetSize(wellSized);
    Set<String> undersized = requireUndersized(smallFiles, 2);
    Set<String> kept = dataFilePaths(smallFiles);
    kept.removeAll(undersized);
    if (kept.isEmpty()) {
      fail("setup error: expected a well-sized data file: " + smallFiles.files());
    }
    long before = dataFiles(smallFiles);

    assertProcess(optimize(smallFiles, MAJOR), MAJOR, SUCCESS);

    assertRewritten(smallFiles, undersized, "undersized files");
    assertKept(smallFiles, kept, "well-sized data files");
    assertDataFilesAtMost(smallFiles, before);
    assertRows(smallFiles);
  }

  /**
   * Full: two new files beside the two the MAJOR left, and a target size of eight times the
   * smallest file, so the smallest new file is a fragment and the files the MAJOR left, two and
   * three times its size, are undersized. A FULL rewrites every data file, and leaves at most one
   * below the minimum target size.
   */
  @Test
  @Order(9)
  void fullMergesFragmentsAndUndersizedFiles() {
    assertNotNull(smallFiles, "the MINOR fragment step must run first");
    smallFiles.report();
    smallFiles.load();
    smallFiles.load();
    smallFiles.setTargetSize(smallestDataFile(smallFiles) * TableProps.DEFAULT_FRAGMENT_RATIO);
    requireFragments(smallFiles, 1);
    requireUndersized(smallFiles, 2);
    Set<String> dataFiles = dataFilePaths(smallFiles);
    long before = dataFiles.size();

    assertProcess(optimize(smallFiles, FULL), FULL, SUCCESS);

    assertRewritten(smallFiles, dataFiles, "data files");
    assertDataFilesAtMost(smallFiles, before);
    assertAtMostOneUndersizedPerPartition(smallFiles);
    assertRows(smallFiles);
  }

  /** Lite and Medium see the same mixed table but must rewrite different data files. */
  @Test
  @Order(10)
  void liteKeepsSegmentDataAndMediumRewritesIt() {
    TestTable mixed = TestTable.create("lifecycle_mixed", catalog());
    mixed.load(100000);
    mixed.deleteSourceRows(91, 20000);
    // Turn the large segment's equality deletes into position deletes, without changing its data.
    useSegmentSizedFiles(mixed);
    assertProcess(optimize(mixed, MINOR), MINOR, SUCCESS);
    Set<String> deletedSegments = new HashSet<>(mixed.positionDeletedRows().keySet());
    assertTrue(!deletedSegments.isEmpty(), "setup must leave position-deleted segment data");
    for (FileInfo file : mixed.files()) {
      if (deletedSegments.contains(file.path())) {
        assertTrue(
            mixed.positionDeletedRows().get(file.path())
                > file.records() * TableProps.DEFAULT_DUPLICATE_RATIO,
            "setup must exceed the Medium delete threshold: " + file);
      }
    }
    mixed.load();
    Set<String> beforeUndersized = dataFilePaths(mixed);
    mixed.load(10000);
    mixed.load(10000);
    Set<String> newFiles = dataFilePaths(mixed);
    newFiles.removeAll(beforeUndersized);
    long largestNew =
        mixed.files().stream()
            .filter(file -> newFiles.contains(file.path()))
            .mapToLong(FileInfo::size)
            .max()
            .orElseThrow();
    mixed.setTargetSize(2 * largestNew);
    Set<String> fragments = requireFragments(mixed, 2);
    Set<String> undersized = requireUndersized(mixed, 2);
    assertTrue(undersized.containsAll(newFiles), "new files must be mergeable undersized files");
    for (String segment : deletedSegments) {
      assertTrue(
          !fragments.contains(segment) && !undersized.contains(segment),
          "the position-deleted file must remain a full-sized segment");
    }
    assertRows(mixed);

    assertProcess(optimize(mixed, MINOR), MINOR, SUCCESS);
    assertRewritten(mixed, fragments, "fragments during Lite");
    assertKept(mixed, undersized, "undersized files during Lite");
    assertKept(mixed, deletedSegments, "position-deleted segment data during Lite");
    assertRows(mixed);

    assertProcess(optimize(mixed, MAJOR), MAJOR, SUCCESS);
    assertRewritten(mixed, undersized, "undersized files during Medium");
    assertRewritten(mixed, deletedSegments, "high-delete segment data during Medium");
    assertRows(mixed);
  }
}

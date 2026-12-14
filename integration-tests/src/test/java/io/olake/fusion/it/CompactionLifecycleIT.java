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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.List;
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
   * equality delete is left, position deletes are, and the data files are untouched, because Fusion
   * converts the deletes of a segment file instead of rewriting the file.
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
    long dataFiles = dataFiles(table);

    assertProcess(optimize(table, MINOR), MINOR, SUCCESS);

    assertNoEqualityDeletes(table);
    assertTrue(
        positionDeletes(table) > 0,
        "the equality deletes became position deletes: " + table.files());
    assertEquals(
        dataFiles,
        dataFiles(table),
        "MINOR converts the deletes, it does not rewrite the data files");
    assertRows(table);
  }

  /** A MAJOR merges the position deletes the MINOR left into the data files: no delete is left. */
  @Test
  @Order(2)
  void majorMergesPositionDeletesIntoTheDataFiles() {
    assertNotNull(table, "the MINOR step must run first");
    assertTrue(
        positionDeletes(table) > 0,
        "setup error: the MINOR step must leave position deletes to merge");

    assertProcess(optimize(table, MAJOR), MAJOR, SUCCESS);

    assertNoDeleteFiles(table);
    assertRows(table);
  }

  /**
   * A FULL clears the equality deletes on its own, without a MINOR and a MAJOR before it: the table
   * is rolled back to the snapshot OLake ingested, where they are still there, and the FULL leaves
   * no delete file at all.
   */
  @Test
  @Order(3)
  void fullClearsTheEqualityDeletesOfTheIngestedSnapshot() {
    assertNotNull(ingested, "the MINOR step must run first");
    table.rollbackTo(ingested);
    requireEqualityDeletes(table, 1);

    assertProcess(optimize(table, FULL), FULL, SUCCESS);

    assertNoDeleteFiles(table);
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
    Set<String> fragments = fragments(partitioned);
    long before = dataFiles(partitioned);

    assertProcess(optimize(partitioned, MAJOR), MAJOR, SUCCESS);

    assertNoEqualityDeletes(partitioned);
    assertRows(partitioned);
    assertRewritten(partitioned, fragments, "fragments");
    assertDataFilesAtMost(partitioned, before);
  }

  /** A FULL on the partitioned table, after another CDC round: no delete file is left. */
  @Test
  @Order(6)
  void fullOnAPartitionedTableClearsEveryDelete() {
    assertNotNull(partitioned, "the partitioned MINOR step must run first");
    partitioned.report();
    partitioned.cdc();
    requireEqualityDeletes(partitioned, 1);
    Set<String> small = fragments(partitioned);
    small.addAll(undersized(partitioned));
    long before = dataFiles(partitioned);

    assertProcess(optimize(partitioned, FULL), FULL, SUCCESS);

    assertNoDeleteFiles(partitioned);
    assertRows(partitioned);
    assertRewritten(partitioned, small, "fragments and undersized files");
    assertDataFilesAtMost(partitioned, before);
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
   * Medium: new fragments beside the file the MINOR left. A MAJOR rewrites every fragment. An
   * undersized file is rewritten only when its bin holds another file, so it is not checked.
   */
  @Test
  @Order(8)
  void majorMergesFragmentsAndUndersizedFiles() {
    assertNotNull(smallFiles, "the MINOR fragment step must run first");
    smallFiles.report();
    smallFiles.load();
    smallFiles.load();
    Set<String> fragments = requireFragments(smallFiles, 1);
    long before = dataFiles(smallFiles);

    assertProcess(optimize(smallFiles, MAJOR), MAJOR, SUCCESS);

    assertRewritten(smallFiles, fragments, "fragments");
    assertDataFilesAtMost(smallFiles, before);
    assertRows(smallFiles);
  }

  /**
   * Full: new fragments beside the files the MAJOR left. A FULL rewrites every fragment and every
   * undersized file.
   */
  @Test
  @Order(9)
  void fullMergesFragmentsAndUndersizedFiles() {
    assertNotNull(smallFiles, "the MINOR fragment step must run first");
    smallFiles.report();
    smallFiles.load();
    smallFiles.load();
    Set<String> small = requireFragments(smallFiles, 1);
    small.addAll(requireUndersized(smallFiles, 1));
    long before = dataFiles(smallFiles);

    assertProcess(optimize(smallFiles, FULL), FULL, SUCCESS);

    assertRewritten(smallFiles, small, "fragments and undersized files");
    assertDataFilesAtMost(smallFiles, before);
    assertRows(smallFiles);
  }
}

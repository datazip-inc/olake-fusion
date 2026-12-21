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

import static io.olake.fusion.it.Contract.OptimizingType.MAJOR;
import static io.olake.fusion.it.Contract.OptimizingType.MINOR;
import static io.olake.fusion.it.Contract.ProcessStatus.RUNNING;
import static io.olake.fusion.it.Contract.ProcessStatus.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.fail;

import io.olake.fusion.it.harness.Await;
import io.olake.fusion.it.harness.Fusion;
import io.olake.fusion.it.harness.Kube;
import io.olake.fusion.it.harness.SparkTable;
import io.olake.fusion.it.harness.SparkTable.FileInfo;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Isolated;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * An OLake sync commits while a compaction of the same table runs, so both start from the same
 * snapshot. The table stays correct only if Fusion commits with the Iceberg client correctly: a
 * rewrite commits with {@code validateFromSnapshot} and the planned snapshot's sequence number, so
 * the equality deletes the sync added after that snapshot still apply to the files the compaction
 * wrote, and do not fail the commit.
 *
 * <p>The tests hold the compaction's task by cordoning every node of the Kind cluster, which every
 * other class's compactions also need, so the class runs alone: {@link Isolated} keeps every other
 * class of the serial lane from running alongside it.
 */
@ExtendWith(Report.class)
@Tag("serial")
@Isolated
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ConcurrentIngestionIT extends ItBase {

  /**
   * A MAJOR rewrites the data files (all fragments at the default target size) and applies the
   * equality deletes it planned with. The sync's equality delete, newer than the planned snapshot,
   * is left in place and still applies to the rewritten files.
   */
  @Test
  @Order(1)
  void majorCommitsOverAConcurrentSync() {
    TestTable t = TestTable.create("concurrent_major");
    t.cdc();
    requireEqualityDeletes(t, 1);

    assertCommitsOverAConcurrentSync(t, MAJOR);
  }

  /**
   * A MINOR converts the planned equality deletes of segment files to position deletes, without
   * rewriting the data files. The sync's equality delete is left in place and still applies.
   */
  @Test
  @Order(2)
  void minorCommitsOverAConcurrentSync() {
    TestTable t = TestTable.create("concurrent_minor");
    t.cdc();
    // Every data file must be a segment file for the conversion to be the planned work.
    useSegmentSizedFiles(t);
    requireEqualityDeletes(t, 1);

    assertCommitsOverAConcurrentSync(t, MINOR);
  }

  /**
   * Starts a process of {@code type}, runs a CDC round and an OLake sync while it runs, and checks
   * the process committed over the sync: it ends SUCCESS, the sync's equality deletes are the only
   * ones left, and the rows match the source, none lost, duplicated or brought back.
   */
  private static void assertCommitsOverAConcurrentSync(TestTable t, String type) {
    Set<String> known = fusion.processIds(t.namespace(), t.name());
    Fusion.Process run;
    String synced;
    Set<String> syncDeletes;
    try {
      Fusion.Process running;
      // Timing trick, not part of the scenario: the sync must commit while the process's task
      // runs. A warm executor rewrites a table this small in well under a second, and an OLake
      // sync takes several. With every node cordoned and the executors deleted, the optimizer
      // holds the task until the nodes are uncordoned, as long as the sync needs.
      Kube.cordonNodes();
      try {
        Kube.deletePodsNow(Kube.EXECUTOR_PODS);
        setCrons(t, type);
        running =
            fusion.awaitProcess(
                t.namespace(),
                t.name(),
                known,
                PROCESS_TIMEOUT,
                p -> RUNNING.equals(p.status()) || p.terminal());
        if (running.terminal()) {
          fail("setup error: the " + type + " ended before the sync: " + running);
        }
        String planned = t.currentSnapshotId();
        Set<String> equalityBefore = paths(t, SparkTable.EQUALITY_DELETES);
        Set<String> positionBefore = paths(t, SparkTable.POSITION_DELETES);

        t.cdc();

        synced = t.currentSnapshotId();
        if (planned.equals(synced)) {
          fail("setup error: the sync committed no snapshot");
        }
        syncDeletes = paths(t, SparkTable.EQUALITY_DELETES);
        syncDeletes.removeAll(equalityBefore);
        if (syncDeletes.isEmpty()) {
          fail("setup error: the sync added no equality delete: " + t.files());
        }
        if (!positionBefore.equals(paths(t, SparkTable.POSITION_DELETES))) {
          fail("setup error: the sync added position deletes: " + t.files());
        }
        Fusion.Process stillRunning =
            fusion.newProcesses(t.namespace(), t.name(), known).stream()
                .filter(p -> p.id().equals(running.id()))
                .findFirst()
                .orElseThrow();
        if (!RUNNING.equals(stillRunning.status())) {
          fail("setup error: the " + type + " ended during the sync: " + stillRunning);
        }
      } finally {
        Kube.uncordonNodes();
      }
      run =
          fusion.awaitProcess(
              t.namespace(),
              t.name(),
              known,
              PROCESS_TIMEOUT,
              p -> p.id().equals(running.id()) && p.terminal());
    } finally {
      setCrons(t);
    }
    Report.process(run);

    assertProcess(run, type, SUCCESS);
    Await.until(
        "Spark sees Fusion's newest snapshot of " + t.ident(),
        Duration.ofMinutes(2),
        () ->
            List.of(
                String.valueOf(t.currentSnapshotId()),
                String.valueOf(fusion.latestSnapshotId(t.namespace(), t.name()))),
        ids -> ids.get(0).equals(ids.get(1)));
    assertNotEquals(synced, t.currentSnapshotId(), "the " + type + " committed over the sync");
    assertEquals(
        syncDeletes,
        paths(t, SparkTable.EQUALITY_DELETES),
        "equality deletes left: the sync's, newer than the planned snapshot");
    assertRows(t);
  }

  /** Paths of the live files of {@code content}. */
  private static Set<String> paths(TestTable t, int content) {
    return t.files().stream()
        .filter(f -> f.content() == content)
        .map(FileInfo::path)
        .collect(Collectors.toCollection(TreeSet::new));
  }
}

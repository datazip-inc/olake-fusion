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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.olake.fusion.it.Contract.Catalog;
import io.olake.fusion.it.Contract.Names;
import io.olake.fusion.it.Contract.ProcessStatus;
import io.olake.fusion.it.Contract.TableProps;
import io.olake.fusion.it.harness.Await;
import io.olake.fusion.it.harness.Env;
import io.olake.fusion.it.harness.Fusion;
import io.olake.fusion.it.harness.Olake;
import io.olake.fusion.it.harness.SparkTable;
import io.olake.fusion.it.harness.SparkTable.FileInfo;
import org.junit.jupiter.api.BeforeAll;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

/** Stack precondition, the per-test table, and the few assertions every test shares. */
abstract class ItBase {
  /** Target size every test table is given, so test files stay small. */
  static final long TARGET_SIZE = 256 * 1024;

  static final String EVERY_MINUTE = "* * * * *";
  static final Duration PROCESS_TIMEOUT = Duration.ofMinutes(10);

  /** {@link FileInfo#partition()} of a file of no partition. */
  private static final String GLOBAL = "{}";

  static Fusion fusion;

  @BeforeAll
  static synchronized void stackPrecondition() {
    if (fusion != null) {
      return;
    }
    Fusion client = new Fusion(Env.FUSION_URL);
    assertEquals(200, client.login(), "login");
    assertFalse(client.currentUser().isNull(), "current user after login");
    assertTrue(
        client.resourceGroups().contains(Names.OPTIMIZER_GROUP),
        "resource groups contain " + Names.OPTIMIZER_GROUP);
    for (Catalog catalog : Catalog.values()) {
      assertTrue(
          client.catalogs().contains(catalog.catalogName()),
          "catalogs contain " + catalog.catalogName());
    }
    Await.until(
        "a live optimizer in " + Names.OPTIMIZER_GROUP,
        Duration.ofMinutes(3),
        client::liveOptimizers,
        optimizers -> !optimizers.isEmpty());
    for (Catalog catalog : Catalog.values()) {
      SparkTable.sql("SHOW NAMESPACES IN " + catalog.catalogName());
    }
    fusion = client;
  }

  /** The catalog this class's tables live in; a subclass runs the same tests on another one. */
  Catalog catalog() {
    return Catalog.JDBC;
  }

  /**
   * One test's table. Every table is written the way a Fusion user's tables are written: OLake
   * syncs a source Postgres database into the catalog, and OLake creates the namespace and the
   * table on the first sync. The source is the oracle for the rows the table must hold.
   */
  static final class TestTable {
    /** Rows of the first sync. */
    private static final int SEED_ROWS = 90;

    /** Rows the CDC round inserts. */
    private static final int CDC_ROWS = 30;

    /**
     * Source rows the CDC round updates and deletes. Together they are more than {@code
     * self-optimizing.major.trigger.duplicate-ratio} (0.1) of the seed sync's rows, which is what
     * makes a MAJOR rewrite the seed data file and its position deletes instead of leaving them.
     */
    private static final int CDC_UPDATES = SEED_ROWS / 2;

    private static final int CDC_DELETES = 3;

    private final SparkTable table;
    private final Olake olake;

    private final Path olakeLogs;
    private long nextSourceId = SEED_ROWS + 1;
    /** The table's {@code self-optimizing.target-size}. */
    private long targetSize = TARGET_SIZE;

    private TestTable(SparkTable table, Olake olake, Path olakeLogs) {
      this.table = table;
      this.olake = olake;
      this.olakeLogs = olakeLogs;
    }

    /**
     * A fresh source database, discovered and synced once: OLake creates the namespace and the
     * table, Fusion picks it up, and the table gets the settings OLake-UI writes.
     */
    static TestTable create(String name) {
      return create(name, Catalog.JDBC);
    }

    /** As {@link #create(String)}, with OLake writing to {@code catalog}. */
    static TestTable create(String name, Catalog catalog) {
      return create(name, catalog, "");
    }

    /**
     * As {@link #create(String, Catalog)}, with OLake partitioning the table by {@code
     * partitionRegex} (OLake's partition setting, e.g. {@code /{region,identity}}); empty for none.
     */
    static TestTable create(String name, Catalog catalog, String partitionRegex) {
      String tableName = catalog.tablePrefix() + name;
      Path workDir = Paths.get("target", "work", Env.RUN_ID, tableName);
      Olake olake = new Olake(tableName, workDir, catalog, partitionRegex);
      Fusion.bindNamespace(olake.namespace(), catalog.catalogName());
      olake.createSource();
      olake.discover();
      olake.insert(1, SEED_ROWS);
      olake.sync();
      SparkTable table =
          new SparkTable(
              catalog.catalogName(), olake.namespace(), Olake.TABLE, !partitionRegex.isEmpty());
      fusion.awaitTableListed(table.namespace(), table.name());
      // OLake-UI's target file size setting, which also enables optimization.
      fusion.setTableProperties(
          table.namespace(),
          table.name(),
          Map.of(TableProps.TARGET_SIZE, String.valueOf(TARGET_SIZE), TableProps.ENABLED, "true"));
      TestTable test = new TestTable(table, olake, workDir.resolve("olake"));
      test.report();
      return test;
    }

    /** Names this table as the one the running test drives, for the run's report. */
    void report() {
      Report.table(table.namespace() + "." + table.name(), olakeLogs);
    }

    /**
     * Changes the target file size, as a user does in OLake-UI's table settings. Optimization stays
     * enabled.
     */
    void setTargetSize(long bytes) {
      fusion.setTableProperties(
          table.namespace(),
          table.name(),
          Map.of(TableProps.TARGET_SIZE, String.valueOf(bytes), TableProps.ENABLED, "true"));
      targetSize = bytes;
    }

    /** The table's target file size. */
    long targetSize() {
      return targetSize;
    }

    // What a test reads of the table, through the user's query engine.

    String namespace() {
      return table.namespace();
    }

    String name() {
      return table.name();
    }

    /** The table as a query engine names it, for a failure message. */
    String ident() {
      return table.ident();
    }

    /** Live data and delete files of the current snapshot. */
    List<FileInfo> files() {
      return table.files();
    }

    /** Rows the live position deletes delete, by the path of the data file they delete from. */
    Map<String, Long> positionDeletedRows() {
      return table.positionDeletedRows();
    }

    /** Id of the snapshot the table points at. */
    String currentSnapshotId() {
      return table.currentSnapshotId();
    }

    /** Health score Fusion serves for this table, as OLake-UI's table list shows it. */
    long healthScore() {
      return fusion.healthScore(table.namespace(), table.name());
    }

    /**
     * Deletes the rows of {@code ids} in the source, without a sync, and in the table with one
     * global equality delete, which OLake never writes. Source and table then agree again. The
     * table must be partitioned by region.
     */
    void addGlobalEqualityDeletes(List<Long> ids) {
      olake.delete(ids);
      table.addGlobalEqualityDeletes(ids);
    }

    /** Time travels the table back to {@code snapshotId}. */
    void rollbackTo(String snapshotId) {
      table.rollbackTo(snapshotId);
    }

    /**
     * One CDC round in the source (updates, deletes, inserts) and an OLake sync: equality deletes
     * and one more data file.
     */
    void cdc() {
      olake.update(ids(1, CDC_UPDATES));
      olake.delete(ids(CDC_UPDATES + 1, CDC_DELETES));
      load(CDC_ROWS);
    }

    /** Deletes a source range and syncs it, leaving OLake's equality deletes for compaction. */
    void deleteSourceRows(long first, int count) {
      olake.delete(ids(first, count));
      olake.sync();
    }

    private static List<Long> ids(long first, int count) {
      List<Long> ids = new ArrayList<>(count);
      for (long id = first; id < first + count; id++) {
        ids.add(id);
      }
      return ids;
    }

    /** {@link #SEED_ROWS} new source rows and an OLake sync: one more data file. */
    void load() {
      load(SEED_ROWS);
    }

    /** New source rows and an OLake sync: one more data file. */
    void load(int rows) {
      olake.insert(nextSourceId, rows);
      nextSourceId += rows;
      olake.sync();
    }

    /** Live rows read through the query engine, as sorted {@code id|region|payload} strings. */
    List<String> rows() {
      return table.rows();
    }

    /** The source rows, as sorted {@code id|region|payload} strings. */
    List<String> expectedRows() {
      return List.copyOf(new TreeSet<>(olake.rows()));
    }
  }

  /**
   * What a user does to compact: sets the crons of {@code types} to every minute, waits for the
   * first process that did work and finished, sets every cron back to Never. Returns that process
   * once Spark sees Fusion's newest snapshot.
   */
  static Fusion.Process optimize(TestTable t, String... types) {
    return optimize(t, null, types);
  }

  /**
   * As {@link #optimize}, and every process the crons produced in the meantime must be of {@code
   * onlyType}: what proves that a lower-priority cron that also fired did not run.
   */
  static Fusion.Process optimizeOnly(TestTable t, String onlyType, String... types) {
    return optimize(t, onlyType, types);
  }

  private static Fusion.Process optimize(TestTable t, String onlyType, String... types) {
    Set<String> known = fusion.processIds(t.namespace(), t.name());
    setCrons(t, types);
    Fusion.Process run;
    try {
      run = fusion.awaitFinishedRun(t.namespace(), t.name(), known, PROCESS_TIMEOUT);
    } finally {
      setCrons(t);
    }
    Report.process(run);
    if (onlyType != null) {
      List<Fusion.Process> all = fusion.newProcesses(t.namespace(), t.name(), known);
      for (Fusion.Process process : all) {
        assertEquals(onlyType, process.type(), "only " + onlyType + " may run, got " + all);
      }
    }
    awaitSparkSeesLatest(t);
    return run;
  }

  /** Waits until Spark reads the snapshot Fusion reports as the table's newest. */
  static void awaitSparkSeesLatest(TestTable t) {
    Await.until(
        "Spark sees Fusion's newest snapshot of " + t.ident(),
        Duration.ofMinutes(2),
        () ->
            List.of(
                String.valueOf(t.currentSnapshotId()),
                String.valueOf(fusion.latestSnapshotId(t.namespace(), t.name()))),
        ids -> ids.get(0).equals(ids.get(1)));
  }

  /**
   * Sets the cron of {@code type} to every minute, waits for the first new process to reach any
   * terminal status (including SKIPPED), sets every cron back to Never and returns that process.
   */
  static Fusion.Process cronFiresOnce(TestTable t, String type) {
    Set<String> known = fusion.processIds(t.namespace(), t.name());
    setCrons(t, type);
    try {
      Fusion.Process run =
          fusion.awaitProcess(
              t.namespace(), t.name(), known, PROCESS_TIMEOUT, Fusion.Process::terminal);
      Report.process(run);
      return run;
    } finally {
      setCrons(t);
    }
  }

  /**
   * Sets the cron of {@code type} to every minute and waits until the new process is RUNNING. A
   * process that ends first is a setup error. The caller sets the crons back to Never.
   *
   * <p>A warm executor rewrites a test table in well under a second, faster than the 3 s poll can
   * see the process RUNNING, so the caller must hold the task first: with the executors deleted,
   * the optimizer holds it until Kubernetes starts a new executor, which takes several seconds;
   * with every node also cordoned, until the nodes are uncordoned.
   */
  static Fusion.Process startAndAwaitRunning(TestTable t, String type, Set<String> known) {
    setCrons(t, type);
    Fusion.Process running =
        fusion.awaitProcess(
            t.namespace(),
            t.name(),
            known,
            PROCESS_TIMEOUT,
            p -> ProcessStatus.RUNNING.equals(p.status()) || p.terminal());
    if (running.terminal()) {
      fail("setup error: the " + type + " ended before it was seen RUNNING: " + running);
    }
    return running;
  }

  /**
   * OLake-UI's schedules: the crons of {@code types} every minute, the others Never. With no types,
   * every cron is Never. Optimization stays enabled, as the UI keeps it once a schedule is set.
   */
  static void setCrons(TestTable t, String... types) {
    Set<String> every = Arrays.stream(types).map(TableProps::cronOf).collect(Collectors.toSet());
    Map<String, String> properties = new TreeMap<>();
    for (String cron :
        List.of(TableProps.MINOR_CRON, TableProps.MAJOR_CRON, TableProps.FULL_CRON)) {
      properties.put(cron, every.contains(cron) ? EVERY_MINUTE : TableProps.NEVER);
    }
    properties.put(TableProps.ENABLED, "true");
    fusion.setTableProperties(t.namespace(), t.name(), properties);
  }

  // Assertions

  static void assertProcess(Fusion.Process run, String type, String status) {
    assertEquals(type, run.type(), "type of " + run);
    assertEquals(status, run.status(), "status of " + run);
  }

  /**
   * Live rows read through Spark equal the rows the source holds. Order carries no meaning: both
   * sides are sorted {@code id|region|payload} strings, compared as lists rather than sets so a
   * duplicated row also fails it.
   */
  static void assertRows(TestTable t) {
    List<String> expected = t.expectedRows();
    List<String> actual = t.rows();
    if (!expected.equals(actual)) {
      Set<String> missing = new TreeSet<>(expected);
      missing.removeAll(actual);
      Set<String> unexpected = new TreeSet<>(actual);
      unexpected.removeAll(expected);
      fail(
          "rows differ: expected "
              + expected.size()
              + ", got "
              + actual.size()
              + "; missing "
              + missing.size()
              + ", unexpected "
              + unexpected.size());
    }
  }

  /** Live data files of the current snapshot. */
  static long dataFiles(TestTable t) {
    return count(t.files(), SparkTable.DATA);
  }

  /** Live position delete files of the current snapshot. */
  static long positionDeletes(TestTable t) {
    return count(t.files(), SparkTable.POSITION_DELETES);
  }

  /** Live equality delete files of the current snapshot. */
  static long equalityDeletes(TestTable t) {
    return count(t.files(), SparkTable.EQUALITY_DELETES);
  }

  /** No equality delete is left: every one of them was applied or converted. */
  static void assertNoEqualityDeletes(TestTable t) {
    assertEquals(0, equalityDeletes(t), "equality deletes in " + t.files());
  }

  /** No delete file of either kind is left: every delete was merged into the data files. */
  static void assertNoDeleteFiles(TestTable t) {
    List<FileInfo> files = t.files();
    assertEquals(0, count(files, SparkTable.EQUALITY_DELETES), "equality deletes in " + files);
    assertEquals(0, count(files, SparkTable.POSITION_DELETES), "position deletes in " + files);
  }

  /**
   * Setup precondition: the table holds at least {@code least} equality delete files. How many of
   * them one OLake sync writes is OLake's business, not Fusion's contract: one CDC round writes a
   * single equality delete file today, so the tests ask for what they need and no more.
   */
  static void requireEqualityDeletes(TestTable t, int least) {
    List<FileInfo> files = t.files();
    long equality = count(files, SparkTable.EQUALITY_DELETES);
    if (equality < least) {
      fail(
          "setup error: expected at least "
              + least
              + " equality delete files before compaction, got "
              + equality
              + ": "
              + files);
    }
  }

  /**
   * Equality delete files of no partition: global deletes, which apply to every partition. Only a
   * partitioned table has them, after {@link TestTable#addGlobalEqualityDeletes}.
   */
  static long globalEqualityDeletes(TestTable t) {
    return t.files().stream()
        .filter(f -> f.content() == SparkTable.EQUALITY_DELETES && GLOBAL.equals(f.partition()))
        .count();
  }

  /** Equality delete files scoped to one partition of a partitioned table. */
  static long partitionEqualityDeletes(TestTable t) {
    return t.files().stream()
        .filter(
            f ->
                f.content() == SparkTable.EQUALITY_DELETES
                    && f.partition() != null
                    && !GLOBAL.equals(f.partition()))
        .count();
  }

  /**
   * Setup precondition: the partitioned table holds at least one global and one partition-scoped
   * equality delete file.
   */
  static void requireGlobalAndPartitionEqualityDeletes(TestTable t) {
    if (globalEqualityDeletes(t) < 1 || partitionEqualityDeletes(t) < 1) {
      fail(
          "setup error: expected global and partition-scoped equality deletes before compaction: "
              + t.files());
    }
  }

  /**
   * Paths of the data files up to {@code target / fragment-ratio}, the bound included, as Fusion's
   * {@code CommonPartitionEvaluator#isFragmentFile} counts them.
   */
  static Set<String> fragments(TestTable t) {
    long fragment = fragmentSize(t);
    return dataFilePaths(t, size -> size <= fragment);
  }

  /**
   * Paths of the data files above {@code target / fragment-ratio} and up to {@code target *
   * min-target-size-ratio}, the upper bound included, as Fusion's {@code
   * CommonPartitionEvaluator#isUndersizedSegmentFile} counts them.
   */
  static Set<String> undersized(TestTable t) {
    long fragment = fragmentSize(t);
    long minTarget = minTargetSize(t);
    return dataFilePaths(t, size -> size > fragment && size <= minTarget);
  }

  /** Paths of every live data file. */
  static Set<String> dataFilePaths(TestTable t) {
    return filePaths(t, SparkTable.DATA);
  }

  /** Paths of the live files of {@code content}. */
  static Set<String> filePaths(TestTable t, int content) {
    return t.files().stream()
        .filter(f -> f.content() == content)
        .map(FileInfo::path)
        .collect(Collectors.toCollection(TreeSet::new));
  }

  /** Setup precondition: the table holds at least {@code least} fragments; returns them. */
  static Set<String> requireFragments(TestTable t, int least) {
    Set<String> fragments = fragments(t);
    if (fragments.size() < least) {
      fail("setup error: expected at least " + least + " fragments: " + t.files());
    }
    return fragments;
  }

  /**
   * Setup precondition: the table holds at least {@code least} undersized data files; returns them.
   */
  static Set<String> requireUndersized(TestTable t, int least) {
    Set<String> undersized = undersized(t);
    if (undersized.size() < least) {
      fail("setup error: expected at least " + least + " undersized data files: " + t.files());
    }
    return undersized;
  }

  /**
   * None of {@code before}, the data files the process had to rewrite, is still live. Only the
   * inputs are checked: a rewrite of a few small files is itself small, so its output can be a
   * fragment again.
   */
  static void assertRewritten(TestTable t, Set<String> before, String what) {
    Set<String> left = dataFilePaths(t);
    left.retainAll(before);
    assertTrue(left.isEmpty(), what + " not rewritten: " + left + " in " + t.files());
  }

  /** Every one of {@code kept}, data files the process had to leave alone, is still live. */
  static void assertKept(TestTable t, Set<String> kept, String what) {
    Set<String> gone = new TreeSet<>(kept);
    gone.removeAll(dataFilePaths(t));
    assertTrue(gone.isEmpty(), what + " rewritten: " + gone + " in " + t.files());
  }

  /**
   * Every partition holds at most one data file up to {@code target * min-target-size-ratio}: the
   * file sizes a FULL leaves. A task writes files of the target size and one remainder, and a
   * partition this small is one task.
   */
  static void assertAtMostOneUndersizedPerPartition(TestTable t) {
    long minTarget = minTargetSize(t);
    Map<String, Long> small =
        t.files().stream()
            .filter(f -> f.content() == SparkTable.DATA && f.size() <= minTarget)
            .collect(
                Collectors.groupingBy(
                    f -> String.valueOf(f.partition()), TreeMap::new, Collectors.counting()));
    small.forEach(
        (partition, count) ->
            assertTrue(
                count <= 1,
                count
                    + " data files below the minimum target size in partition "
                    + partition
                    + ": "
                    + t.files()));
  }

  /** Compaction did not add data files: the table has at most {@code before} of them. */
  static void assertDataFilesAtMost(TestTable t, long before) {
    long after = dataFiles(t);
    assertTrue(after <= before, "data files " + after + " > " + before + ": " + t.files());
  }

  /** Setup precondition: the table holds at least one delete file. */
  static void requireDeleteFiles(TestTable t) {
    List<FileInfo> files = t.files();
    if (count(files, SparkTable.DATA) == files.size()) {
      fail("setup error: expected delete files before compaction: " + files);
    }
  }

  /**
   * Gives the table a target size under which every one of its data files is a full segment file,
   * so a MINOR converts their equality deletes to position deletes instead of rewriting the files
   * whole.
   *
   * <p>Fusion calls a data file a fragment below {@code target / fragment-ratio} and an undersized
   * segment up to {@code target * min-target-size-ratio}; only what is above that is a segment
   * file, and {@code segmentShouldRewritePos} (the conversion) is reached for segment files alone.
   * The smallest data file of the table is therefore target enough: it puts every file above {@code
   * target * 0.75} and far above {@code target / 8}.
   */
  static void useSegmentSizedFiles(TestTable t) {
    t.setTargetSize(smallestDataFile(t));
  }

  /**
   * Gives the table a target size under which every one of its data files is a fragment, with room:
   * {@code target / fragment-ratio} is twice the largest data file, so a file merged from a few of
   * them is no longer a fragment.
   */
  static void useFragmentSizedFiles(TestTable t) {
    t.setTargetSize(2 * largestDataFile(t) * TableProps.DEFAULT_FRAGMENT_RATIO);
  }

  /** Size of the smallest live data file. */
  static long smallestDataFile(TestTable t) {
    return dataFileSizes(t)
        .min()
        .orElseThrow(() -> new IllegalStateException("no data files in " + t.ident()));
  }

  /** Size of the largest live data file. */
  static long largestDataFile(TestTable t) {
    return dataFileSizes(t)
        .max()
        .orElseThrow(() -> new IllegalStateException("no data files in " + t.ident()));
  }

  // Helpers

  private static LongStream dataFileSizes(TestTable t) {
    return t.files().stream().filter(f -> f.content() == SparkTable.DATA).mapToLong(FileInfo::size);
  }

  private static long fragmentSize(TestTable t) {
    return t.targetSize() / TableProps.DEFAULT_FRAGMENT_RATIO;
  }

  private static long minTargetSize(TestTable t) {
    return (long) (t.targetSize() * TableProps.DEFAULT_MIN_TARGET_SIZE_RATIO);
  }

  private static Set<String> dataFilePaths(TestTable t, LongPredicate size) {
    return t.files().stream()
        .filter(f -> f.content() == SparkTable.DATA && size.test(f.size()))
        .map(FileInfo::path)
        .collect(Collectors.toCollection(TreeSet::new));
  }

  private static long count(List<FileInfo> files, int content) {
    return files.stream().filter(f -> f.content() == content).count();
  }
}

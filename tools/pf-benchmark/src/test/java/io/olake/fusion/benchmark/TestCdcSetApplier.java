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

package io.olake.fusion.benchmark;

import static io.olake.fusion.benchmark.BenchmarkFixtures.S0_ROWS;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET1_RF1;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET1_RF3;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET2_RF1;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET2_RF3;
import static io.olake.fusion.benchmark.BenchmarkFixtures.catalog;
import static io.olake.fusion.benchmark.BenchmarkFixtures.createS0Table;
import static io.olake.fusion.benchmark.BenchmarkFixtures.rewriteAll;
import static io.olake.fusion.benchmark.BenchmarkFixtures.row;
import static io.olake.fusion.benchmark.BenchmarkFixtures.rows;
import static io.olake.fusion.benchmark.BenchmarkFixtures.set;
import static io.olake.fusion.benchmark.BenchmarkFixtures.snapshots;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

class TestCdcSetApplier {
  private static final TableIdentifier ID = TableIdentifier.of("tpch", "lineitem");

  @TempDir Path dir;

  @Test
  void appliesSetAsOneRowDelta() {
    Table table = createS0Table(catalog(dir.resolve("warehouse")), ID);

    CdcSetApplier.apply(table, 1, set(dir, 1, SET1_RF1, SET1_RF3));

    List<Snapshot> snapshots = snapshots(table);
    assertEquals(2, snapshots.size());
    Snapshot snapshot = table.currentSnapshot();
    assertEquals("1", snapshot.summary().get(SnapshotKeys.SET_NUMBER));
    List<DataFile> dataFiles = list(snapshot.addedDataFiles(table.io()));
    long dataRows = dataFiles.stream().mapToLong(DataFile::recordCount).sum();
    assertTrue(dataFiles.size() >= 2, "RF1 data files plus one RF3 data file");
    assertEquals(SET1_RF1.size() + SET1_RF3.size(), dataRows);
    List<DeleteFile> deletes = list(snapshot.addedDeleteFiles(table.io()));
    assertEquals(1, deletes.size());
    assertEquals(FileContent.EQUALITY_DELETES, deletes.get(0).content());
    assertEquals(
        List.of(
            table.schema().findField("l_orderkey").fieldId(),
            table.schema().findField("l_linenumber").fieldId()),
        deletes.get(0).equalityFieldIds());
    assertEquals(SET1_RF3.size(), deletes.get(0).recordCount());
  }

  @Test
  void sameSetGivesSameRowsOnBothArms() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));
    Table spark = createS0Table(catalog, TableIdentifier.of("tpch", "lineitem_spark"));
    Table fusion = createS0Table(catalog, TableIdentifier.of("tpch", "lineitem_fusion"));

    for (Table table : List.of(spark, fusion)) {
      CdcSetApplier.apply(table, 1, set(dir, 1, SET1_RF1, SET1_RF3));
      CdcSetApplier.apply(table, 2, set(dir, 2, SET2_RF1, SET2_RF3));
    }

    assertEquals(rows(spark), rows(fusion));
  }

  @Test
  void updatedRowsReplaceCurrentRows() {
    Table table = createS0Table(catalog(dir.resolve("warehouse")), ID);

    CdcSetApplier.apply(table, 1, set(dir, 1, SET1_RF1, SET1_RF3));

    assertEquals(S0_ROWS.size() + SET1_RF1.size(), rows(table).size());
    Record updated = row(table, 1L, 1);
    assertEquals("rf3 set 1", updated.getField("l_comment"));
    Record sameOrderNotKeyed = row(table, 1L, 2);
    assertEquals("original comment", sameOrderNotKeyed.getField("l_comment"));
    assertEquals(1, count(rows(table), 1L, 1), "only the updated version of (1, 1) remains");
  }

  @Test
  void commitsWhileRewriteCommitsConcurrently() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));
    createS0Table(catalog, ID);
    Table ingestionView = catalog.loadTable(ID);
    rewriteAll(catalog.loadTable(ID));

    CdcSetApplier.apply(ingestionView, 1, set(dir, 1, SET1_RF1, SET1_RF3));

    Table table = catalog.loadTable(ID);
    assertEquals("1", table.currentSnapshot().summary().get(SnapshotKeys.SET_NUMBER));
    assertEquals(S0_ROWS.size() + SET1_RF1.size(), rows(table).size());
    assertEquals(1, count(rows(table), 1L, 1));
    assertEquals("rf3 set 1", row(table, 1L, 1).getField("l_comment"));
  }

  @Test
  void commitsWhenRewriteLandsBetweenScanAndCommit() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));
    createS0Table(catalog, ID);
    Table ingestionView = catalog.loadTable(ID);

    // a compaction commits after the set read the current rows and before the row delta commits
    CdcSetApplier.apply(
        ingestionView, 1, set(dir, 1, SET1_RF1, SET1_RF3), () -> rewriteAll(catalog.loadTable(ID)));

    Table table = catalog.loadTable(ID);
    assertEquals("1", table.currentSnapshot().summary().get(SnapshotKeys.SET_NUMBER));
    assertEquals(S0_ROWS.size() + SET1_RF1.size(), rows(table).size());
    assertEquals(1, count(rows(table), 1L, 1));
    assertEquals("rf3 set 1", row(table, 1L, 1).getField("l_comment"));
  }

  private static long count(List<Record> rows, long orderKey, int lineNumber) {
    return rows.stream()
        .filter(r -> r.getField("l_orderkey").equals(orderKey))
        .filter(r -> r.getField("l_linenumber").equals(lineNumber))
        .count();
  }

  private static <T> List<T> list(Iterable<T> items) {
    return StreamSupport.stream(items.spliterator(), false).collect(Collectors.toList());
  }
}

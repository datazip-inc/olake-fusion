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
import static io.olake.fusion.benchmark.BenchmarkFixtures.catalog;
import static io.olake.fusion.benchmark.BenchmarkFixtures.rows;
import static io.olake.fusion.benchmark.BenchmarkFixtures.snapshots;
import static io.olake.fusion.benchmark.BenchmarkFixtures.write;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.InputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

class TestS0Loader {
  private static final TableIdentifier SPARK_ARM = TableIdentifier.of("tpch", "lineitem_spark");
  private static final TableIdentifier FUSION_ARM = TableIdentifier.of("tpch", "lineitem_fusion");

  @TempDir Path dir;

  @Test
  void createsV2UnpartitionedTableWithIdentifierFields() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));

    S0Loader.load(catalog, SPARK_ARM, s0Input());

    Table table = catalog.loadTable(SPARK_ARM);
    assertEquals(2, ((HasTableOperations) table).operations().current().formatVersion());
    assertTrue(table.spec().isUnpartitioned());
    assertEquals(Set.of("l_orderkey", "l_linenumber"), table.schema().identifierFieldNames());
  }

  @Test
  void loadsS0AsOneAppendAndRecordsRowCount() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));

    Optional<Long> s0 = S0Loader.load(catalog, SPARK_ARM, s0Input());

    Table table = catalog.loadTable(SPARK_ARM);
    List<Snapshot> snapshots = snapshots(table);
    assertEquals(1, snapshots.size());
    Snapshot snapshot = snapshots.get(0);
    assertEquals(DataOperations.APPEND, snapshot.operation());
    assertEquals(Optional.of(snapshot.snapshotId()), s0);
    assertEquals(String.valueOf(S0_ROWS.size()), snapshot.summary().get(SnapshotKeys.S0_ROW_COUNT));
    assertEquals(S0_ROWS.size(), rows(table).size());
  }

  @Test
  void secondLoadCommitsNothing() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));
    S0Loader.load(catalog, SPARK_ARM, s0Input());

    Optional<Long> second = S0Loader.load(catalog, SPARK_ARM, s0Input());

    assertEquals(Optional.empty(), second);
    assertEquals(1, snapshots(catalog.loadTable(SPARK_ARM)).size());
  }

  @Test
  void sameInputGivesSameFilesOnBothArms() {
    HadoopCatalog catalog = catalog(dir.resolve("warehouse"));

    S0Loader.load(catalog, SPARK_ARM, s0Input());
    S0Loader.load(catalog, FUSION_ARM, s0Input());

    List<DataFile> spark = dataFiles(catalog.loadTable(SPARK_ARM));
    List<DataFile> fusion = dataFiles(catalog.loadTable(FUSION_ARM));
    assertEquals(sizes(spark), sizes(fusion));
    assertTrue(Collections.disjoint(paths(spark), paths(fusion)));
  }

  @Test
  void createsMissingNamespace() {
    // like a REST catalog, InMemoryCatalog does not create namespaces implicitly
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("rest-like", Map.of());

    S0Loader.load(catalog, SPARK_ARM, s0Input());

    assertEquals(S0_ROWS.size(), rows(catalog.loadTable(SPARK_ARM)).size());
  }

  private InputFile s0Input() {
    return write(dir, "lineitem.tbl", S0_ROWS);
  }

  private static List<DataFile> dataFiles(Table table) {
    return StreamSupport.stream(
            table.currentSnapshot().addedDataFiles(table.io()).spliterator(), false)
        .collect(Collectors.toList());
  }

  private static List<Long> sizes(List<DataFile> files) {
    return files.stream().map(DataFile::fileSizeInBytes).sorted().collect(Collectors.toList());
  }

  private static Set<String> paths(List<DataFile> files) {
    return files.stream().map(f -> f.path().toString()).collect(Collectors.toSet());
  }
}

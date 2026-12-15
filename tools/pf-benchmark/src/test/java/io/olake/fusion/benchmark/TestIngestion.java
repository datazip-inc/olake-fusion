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

import static io.olake.fusion.benchmark.BenchmarkFixtures.SET1_RF1;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET1_RF3;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET2_RF1;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET2_RF3;
import static io.olake.fusion.benchmark.BenchmarkFixtures.catalog;
import static io.olake.fusion.benchmark.BenchmarkFixtures.createS0Table;
import static io.olake.fusion.benchmark.BenchmarkFixtures.set;
import static io.olake.fusion.benchmark.BenchmarkFixtures.snapshots;
import static io.olake.fusion.benchmark.BenchmarkFixtures.threeSets;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

class TestIngestion {
  private static final TableIdentifier ID = TableIdentifier.of("tpch", "lineitem");

  @TempDir Path dir;

  @Test
  void appliesFirstMissingSetAfterFailedRun() {
    Table table = createS0Table(catalog(dir.resolve("warehouse")), ID);
    InputSets sets = threeSets(dir);
    Ingestion.runOnce(table, sets);
    Ingestion.runOnce(table, sets);
    // a run that failed before committing leaves no trace in the table

    int applied = Ingestion.runOnce(table, sets);

    assertEquals(3, applied);
    List<Snapshot> snapshots = snapshots(table);
    assertEquals("3", table.currentSnapshot().summary().get(SnapshotKeys.SET_NUMBER));
    assertEquals(
        1,
        snapshots.stream()
            .filter(s -> "2".equals(s.summary().get(SnapshotKeys.SET_NUMBER)))
            .count());
  }

  @Test
  void noPreparedSetFails() {
    Table table = createS0Table(catalog(dir.resolve("warehouse")), ID);
    CdcSet set1 = set(dir, 1, SET1_RF1, SET1_RF3);
    CdcSet set2 = set(dir, 2, SET2_RF1, SET2_RF3);
    InputSets twoSets =
        k -> k == 1 ? Optional.of(set1) : k == 2 ? Optional.of(set2) : Optional.empty();
    Ingestion.runOnce(table, twoSets);
    Ingestion.runOnce(table, twoSets);
    int before = snapshots(table).size();

    BenchmarkException e =
        assertThrows(BenchmarkException.class, () -> Ingestion.runOnce(table, twoSets));

    assertTrue(e.getMessage().contains("no set 3 prepared"), e.getMessage());
    assertEquals(before, snapshots(table).size());
  }
}

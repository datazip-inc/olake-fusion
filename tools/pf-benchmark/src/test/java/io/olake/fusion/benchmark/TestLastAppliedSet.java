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
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET2_RF1;
import static io.olake.fusion.benchmark.BenchmarkFixtures.SET3_RF1;
import static io.olake.fusion.benchmark.BenchmarkFixtures.catalog;
import static io.olake.fusion.benchmark.BenchmarkFixtures.commitSetMarker;
import static io.olake.fusion.benchmark.BenchmarkFixtures.createS0Table;
import static io.olake.fusion.benchmark.BenchmarkFixtures.rewriteAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

class TestLastAppliedSet {
  private static final TableIdentifier ID = TableIdentifier.of("tpch", "lineitem");

  @TempDir Path dir;

  @Test
  void tableWithOnlyS0IsAtSetZero() {
    Table table = createS0Table(catalog(dir), ID);

    assertEquals(0, LastAppliedSet.read(table));
  }

  @Test
  void skipsSnapshotsWithoutSetKey() {
    Table table = createS0Table(catalog(dir), ID);
    commitSetMarker(table, 1, SET1_RF1);
    commitSetMarker(table, 2, SET2_RF1);
    commitSetMarker(table, 3, SET3_RF1);
    rewriteAll(table);
    table.refresh();
    assertNull(table.currentSnapshot().summary().get(SnapshotKeys.SET_NUMBER));

    assertEquals(3, LastAppliedSet.read(table));
  }
}

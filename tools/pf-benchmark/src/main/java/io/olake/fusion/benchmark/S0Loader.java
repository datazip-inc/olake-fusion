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

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.TaskWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;

/** Creates the lineitem table and loads S0 (R1, R2). */
public final class S0Loader {
  private static final Logger LOG = LoggerFactory.getLogger(S0Loader.class);

  private S0Loader() {}

  /**
   * Creates the table if needed and commits S0 from a TPC-H lineitem file.
   *
   * @return the S0 snapshot id, or empty when the table already has a snapshot
   */
  public static Optional<Long> load(Catalog catalog, TableIdentifier table, InputFile lineitem) {
    // REST catalogs, unlike Hadoop catalogs, need the namespace before the table
    if (catalog instanceof SupportsNamespaces
        && !((SupportsNamespaces) catalog).namespaceExists(table.namespace())) {
      ((SupportsNamespaces) catalog).createNamespace(table.namespace());
    }
    if (!catalog.tableExists(table)) {
      catalog.createTable(
          table,
          Lineitem.SCHEMA,
          PartitionSpec.unpartitioned(),
          Map.of(TableProperties.FORMAT_VERSION, "2"));
    }
    Table lineitemTable = catalog.loadTable(table);
    if (lineitemTable.currentSnapshot() != null) {
      LOG.info("{}: S0 exists already", table);
      return Optional.empty();
    }

    TaskWriter<Record> writer = Lineitem.dataWriter(lineitemTable);
    long rows;
    DataFile[] files;
    try {
      rows = Lineitem.forEachRow(lineitem, writer::write);
      files = writer.dataFiles();
    } catch (IOException | RuntimeException e) {
      abort(writer, e);
      throw new BenchmarkException(table + ": S0 load failed: " + e.getMessage());
    }

    AppendFiles append = lineitemTable.newAppend();
    for (DataFile file : files) {
      append.appendFile(file);
    }
    append.set(SnapshotKeys.S0_ROW_COUNT, String.valueOf(rows)).commit();
    long snapshotId = lineitemTable.currentSnapshot().snapshotId();
    LOG.info(
        "{}: S0 loaded, {} rows in {} files, snapshot {}", table, rows, files.length, snapshotId);
    return Optional.of(snapshotId);
  }

  private static void abort(TaskWriter<Record> writer, Exception cause) {
    try {
      writer.abort();
    } catch (IOException e) {
      cause.addSuppressed(e);
    }
  }
}

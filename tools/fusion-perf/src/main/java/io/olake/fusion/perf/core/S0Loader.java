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

package io.olake.fusion.perf.core;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.TaskWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Optional;

/** Loads S0, the TPC-H lineitem rows, as one append. */
public final class S0Loader {
  private static final Logger LOG = LoggerFactory.getLogger(S0Loader.class);

  private S0Loader() {}

  /**
   * Commits S0 from a dbgen lineitem file.
   *
   * @return the S0 snapshot id, or empty when the table already has a snapshot
   */
  public static Optional<Long> load(Table table, InputFile lineitem) {
    table.refresh();
    if (table.currentSnapshot() != null) {
      LOG.info("{}: S0 exists already", table.name());
      return Optional.empty();
    }

    TaskWriter<Record> writer = Lineitem.dataWriter(table);
    long rows;
    DataFile[] files;
    try {
      rows = Lineitem.forEachRow(lineitem, writer::write);
      files = writer.dataFiles();
    } catch (IOException | RuntimeException e) {
      abort(writer, e);
      throw new PerfException(table.name() + ": S0 load failed: " + e.getMessage(), e);
    }

    AppendFiles append = table.newAppend();
    for (DataFile file : files) {
      append.appendFile(file);
    }
    append.set(SnapshotKeys.S0_ROW_COUNT, String.valueOf(rows)).commit();
    long snapshotId = table.currentSnapshot().snapshotId();
    LOG.info(
        "{}: S0 loaded, {} rows in {} files, snapshot {}",
        table.name(),
        rows,
        files.length,
        snapshotId);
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

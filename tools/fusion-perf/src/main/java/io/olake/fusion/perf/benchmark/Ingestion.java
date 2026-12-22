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

package io.olake.fusion.perf.benchmark;

import io.olake.fusion.perf.core.PerfException;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * One CDC tick on one arm's table: the next prepared set, RF1 inserts and RF3 updates, as one row
 * delta, so a reader sees the whole set or none of it.
 */
final class Ingestion {
  private static final Logger LOG = LoggerFactory.getLogger(Ingestion.class);

  private Ingestion() {}

  /**
   * Applies set k + 1, k being the set in the latest ingestion snapshot's summary (D-3).
   *
   * @return the commit, or null when set k + 1 is not prepared
   */
  static CommitRow applyNext(BenchmarkEnv env, Table table) {
    table.refresh();
    int next = lastAppliedSet(table) + 1;
    BenchmarkSettings settings = env.settings();
    FileIO io = env.io();
    InputFile rf1 = io.newInputFile(Prepare.rf1Location(settings, next));
    InputFile rf3 = io.newInputFile(Prepare.rf3Location(settings, next));
    if (!rf1.exists() || !rf3.exists()) {
      LOG.info("{}: no set {} prepared", table.name(), next);
      return null;
    }
    long targetSize = settings.targetSizeBytes();

    // RF1: plain appends (D-12)
    TaskWriter<Record> inserts = Lineitem.dataWriter(table, targetSize);
    // RF3: the rows of the set's orders, deleted by key and written again with RF3's new values;
    // prepared, so no read of the table (Prepare's class comment)
    List<Record> rf3Rows = new ArrayList<>();
    forEachLine(rf3, line -> rf3Rows.add(Lineitem.parse(line)));
    TaskWriter<Record> updates = Lineitem.dataWriter(table, targetSize);
    DataFile[] insertFiles;
    DataFile[] updateFiles;
    DeleteFile deletes = null;
    try {
      forEachLine(rf1, line -> write(inserts, Lineitem.parse(line)));
      for (Record row : rf3Rows) {
        updates.write(Lineitem.rf3Update(row, next));
      }
      insertFiles = inserts.dataFiles();
      updateFiles = updates.dataFiles();
      if (!rf3Rows.isEmpty()) {
        deletes = Lineitem.writeEqualityDeletes(table, rf3Rows);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(table.name() + ": writing set " + next + " failed", e);
    }

    RowDelta delta = table.newRowDelta();
    for (DataFile file : insertFiles) {
      delta.addRows(file);
    }
    for (DataFile file : updateFiles) {
      delta.addRows(file);
    }
    if (deletes != null) {
      delta.addDeletes(deletes);
    }
    // a conflict is retried by Iceberg (commit.retry.*); a commit that still fails throws
    delta.set(Prepare.SET_KEY, String.valueOf(next)).commit();
    LOG.info("{}: set {} applied, {} rows updated", table.name(), next, rf3Rows.size());
    return CommitRow.ingestion(
        Instant.ofEpochMilli(table.currentSnapshot().timestampMillis()), next, rf3Rows.size());
  }

  /** The set in the summary of the newest snapshot that has one; compactions carry none. */
  static int lastAppliedSet(Table table) {
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      String set = snapshot.summary().get(Prepare.SET_KEY);
      if (set != null) {
        return Integer.parseInt(set);
      }
    }
    throw new PerfException(table.name() + ": no snapshot has " + Prepare.SET_KEY + "; not S0?");
  }

  private static void forEachLine(InputFile file, Consumer<String> consumer) {
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(file.newStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          consumer.accept(line);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + file.location(), e);
    }
  }

  private static void write(TaskWriter<Record> writer, Record row) {
    try {
      writer.write(row);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}

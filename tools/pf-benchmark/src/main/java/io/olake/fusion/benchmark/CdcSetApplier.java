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

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.TaskWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Applies one CDC set as one row delta (R3, R6). */
public final class CdcSetApplier {
  private static final Logger LOG = LoggerFactory.getLogger(CdcSetApplier.class);

  private CdcSetApplier() {}

  /** Commits the set and returns the new snapshot id. */
  public static long apply(Table table, int setNumber, CdcSet set) {
    return apply(table, setNumber, set, () -> {});
  }

  /** As {@link #apply}, running {@code beforeCommit} between the scan and the commit (tests). */
  static long apply(Table table, int setNumber, CdcSet set, Runnable beforeCommit) {
    table.refresh();
    Map<Long, Set<Integer>> keys = readKeys(set.rf3Keys());
    List<Record> current = currentRows(table, keys);

    TaskWriter<Record> inserts = Lineitem.dataWriter(table);
    TaskWriter<Record> updates = Lineitem.dataWriter(table);
    DataFile[] insertFiles;
    DataFile[] updateFiles;
    DeleteFile deleteFile = null;
    try {
      Lineitem.forEachRow(set.rf1Rows(), inserts::write);
      for (Record row : current) {
        updates.write(Rf3Update.apply(row, setNumber));
      }
      insertFiles = inserts.dataFiles();
      updateFiles = updates.dataFiles();
      if (!current.isEmpty()) {
        deleteFile = writeDeletes(table, current);
      }
    } catch (IOException | RuntimeException e) {
      // files written so far are never committed; they stay as harmless orphans
      abort(e, inserts, updates);
      throw new BenchmarkException(
          table.name() + ": writing set " + setNumber + " failed: " + e.getMessage());
    }

    beforeCommit.run();
    RowDelta delta = table.newRowDelta();
    for (DataFile file : insertFiles) {
      delta.addRows(file);
    }
    for (DataFile file : updateFiles) {
      delta.addRows(file);
    }
    if (deleteFile != null) {
      delta.addDeletes(deleteFile);
    }
    delta.set(SnapshotKeys.SET_NUMBER, String.valueOf(setNumber)).commit();
    long snapshotId = table.currentSnapshot().snapshotId();
    LOG.info(
        "{}: set {} applied, {} updated rows, snapshot {}",
        table.name(),
        setNumber,
        current.size(),
        snapshotId);
    return snapshotId;
  }

  /** RF3 keys: one (l_orderkey|l_linenumber) pair per line. */
  private static Map<Long, Set<Integer>> readKeys(InputFile file) {
    Map<Long, Set<Integer>> keys = new HashMap<>();
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(file.newStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          String[] pair = line.split("\\|");
          keys.computeIfAbsent(Long.parseLong(pair[0]), k -> new HashSet<>())
              .add(Integer.parseInt(pair[1]));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + file.location(), e);
    }
    return keys;
  }

  /**
   * Current rows (deletes applied) whose (l_orderkey, l_linenumber) is a key; missing keys skipped.
   */
  private static List<Record> currentRows(Table table, Map<Long, Set<Integer>> keys) {
    List<Record> rows = new ArrayList<>();
    if (keys.isEmpty()) {
      return rows;
    }
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table)
            .where(Expressions.in(Lineitem.ORDER_KEY, keys.keySet().toArray()))
            .build()) {
      for (Record row : records) {
        Set<Integer> lines = keys.get((Long) row.getField(Lineitem.ORDER_KEY));
        if (lines != null && lines.contains((Integer) row.getField(Lineitem.LINE_NUMBER))) {
          rows.add(row.copy());
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + table.name(), e);
    }
    return rows;
  }

  private static Schema deleteSchema(Table table) {
    return table.schema().select(Lineitem.ORDER_KEY, Lineitem.LINE_NUMBER);
  }

  /** One equality-delete file on (l_orderkey, l_linenumber) for the rows being replaced. */
  private static DeleteFile writeDeletes(Table table, List<Record> rows) throws IOException {
    Schema keySchema = deleteSchema(table);
    int[] keyIds = keySchema.columns().stream().mapToInt(field -> field.fieldId()).toArray();
    GenericAppenderFactory factory =
        new GenericAppenderFactory(table.schema(), table.spec(), keyIds, keySchema, null);
    EqualityDeleteWriter<Record> writer =
        factory.newEqDeleteWriter(
            Lineitem.fileFactory(table).newOutputFile(), FileFormat.PARQUET, null);
    try (EqualityDeleteWriter<Record> closing = writer) {
      for (Record row : rows) {
        closing.write(key(keySchema, row));
      }
    }
    return writer.toDeleteFile();
  }

  private static Record key(Schema keySchema, Record row) {
    GenericRecord key = GenericRecord.create(keySchema);
    key.setField(Lineitem.ORDER_KEY, row.getField(Lineitem.ORDER_KEY));
    key.setField(Lineitem.LINE_NUMBER, row.getField(Lineitem.LINE_NUMBER));
    return key;
  }

  private static void abort(Exception cause, TaskWriter<?>... writers) {
    for (TaskWriter<?> writer : writers) {
      try {
        writer.abort();
      } catch (IOException e) {
        cause.addSuppressed(e);
      }
    }
  }
}

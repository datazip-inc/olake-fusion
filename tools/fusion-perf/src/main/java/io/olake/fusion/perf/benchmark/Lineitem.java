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

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;

/**
 * TPC-H lineitem: its schema, dbgen's text rows, RF3's update and the writers. Schema, parse and
 * the RF3 formulas are those of {@code scripts/BuildDataset.java}, the regression dataset's
 * builder.
 */
final class Lineitem {
  static final String ORDER_KEY = "l_orderkey";
  static final String LINE_NUMBER = "l_linenumber";

  /** (l_orderkey, l_linenumber) is the primary key and the equality delete key. */
  static final Schema SCHEMA =
      new Schema(
          List.of(
              Types.NestedField.required(1, ORDER_KEY, Types.LongType.get()),
              Types.NestedField.required(2, "l_partkey", Types.LongType.get()),
              Types.NestedField.required(3, "l_suppkey", Types.LongType.get()),
              Types.NestedField.required(4, LINE_NUMBER, Types.IntegerType.get()),
              Types.NestedField.required(5, "l_quantity", Types.DecimalType.of(15, 2)),
              Types.NestedField.required(6, "l_extendedprice", Types.DecimalType.of(15, 2)),
              Types.NestedField.required(7, "l_discount", Types.DecimalType.of(15, 2)),
              Types.NestedField.required(8, "l_tax", Types.DecimalType.of(15, 2)),
              Types.NestedField.required(9, "l_returnflag", Types.StringType.get()),
              Types.NestedField.required(10, "l_linestatus", Types.StringType.get()),
              Types.NestedField.required(11, "l_shipdate", Types.DateType.get()),
              Types.NestedField.required(12, "l_commitdate", Types.DateType.get()),
              Types.NestedField.required(13, "l_receiptdate", Types.DateType.get()),
              Types.NestedField.required(14, "l_shipinstruct", Types.StringType.get()),
              Types.NestedField.required(15, "l_shipmode", Types.StringType.get()),
              Types.NestedField.required(16, "l_comment", Types.StringType.get())),
          Set.of(1, 4));

  private Lineitem() {}

  /** Parses one dbgen .tbl lineitem line (fields separated by '|', with a trailing '|'). */
  static Record parse(String line) {
    String[] f = line.split("\\|");
    GenericRecord row = GenericRecord.create(SCHEMA);
    row.setField(ORDER_KEY, Long.parseLong(f[0]));
    row.setField("l_partkey", Long.parseLong(f[1]));
    row.setField("l_suppkey", Long.parseLong(f[2]));
    row.setField(LINE_NUMBER, Integer.parseInt(f[3]));
    row.setField("l_quantity", new BigDecimal(f[4]).setScale(2));
    row.setField("l_extendedprice", new BigDecimal(f[5]).setScale(2));
    row.setField("l_discount", new BigDecimal(f[6]).setScale(2));
    row.setField("l_tax", new BigDecimal(f[7]).setScale(2));
    row.setField("l_returnflag", f[8]);
    row.setField("l_linestatus", f[9]);
    row.setField("l_shipdate", LocalDate.parse(f[10]));
    row.setField("l_commitdate", LocalDate.parse(f[11]));
    row.setField("l_receiptdate", LocalDate.parse(f[12]));
    row.setField("l_shipinstruct", f[13]);
    row.setField("l_shipmode", f[14]);
    row.setField("l_comment", f[15]);
    return row;
  }

  /** The RF3 update of a row for set k: a copy with the design's deterministic new values. */
  static Record rf3Update(Record row, int k) {
    long orderKey = (Long) row.getField(ORDER_KEY);
    int lineNumber = (Integer) row.getField(LINE_NUMBER);
    long partKey = (Long) row.getField("l_partkey");
    long quantity = 1 + Math.floorMod(orderKey + 7L * lineNumber + k, 50L);
    // TPC-H p_retailprice: (90000 + ((p div 10) mod 20001) + 100 * (p mod 1000)) / 100
    BigDecimal retailPrice = cents(90000 + (partKey / 10) % 20001 + 100 * (partKey % 1000));
    Record updated = row.copy();
    updated.setField("l_quantity", cents(quantity * 100));
    updated.setField(
        "l_extendedprice", BigDecimal.valueOf(quantity).multiply(retailPrice).setScale(2));
    updated.setField("l_discount", cents(Math.floorMod(orderKey + lineNumber + k, 11L)));
    updated.setField("l_tax", cents(Math.floorMod(orderKey + 2L * lineNumber + k, 9L)));
    updated.setField("l_comment", "rf3 set " + k);
    return updated;
  }

  /** A Parquet data writer that rolls to a new file at {@code targetSize} bytes. */
  static TaskWriter<Record> dataWriter(Table table, long targetSize) {
    return new UnpartitionedWriter<>(
        table.spec(),
        FileFormat.PARQUET,
        new GenericAppenderFactory(table.schema(), table.spec()),
        fileFactory(table),
        table.io(),
        targetSize);
  }

  /** One Parquet equality delete file on (l_orderkey, l_linenumber) for {@code rows}. */
  static DeleteFile writeEqualityDeletes(Table table, List<Record> rows) throws IOException {
    Schema keySchema = table.schema().select(ORDER_KEY, LINE_NUMBER);
    int[] keyIds = keySchema.columns().stream().mapToInt(Types.NestedField::fieldId).toArray();
    GenericAppenderFactory factory =
        new GenericAppenderFactory(table.schema(), table.spec(), keyIds, keySchema, null);
    EqualityDeleteWriter<Record> writer =
        factory.newEqDeleteWriter(fileFactory(table).newOutputFile(), FileFormat.PARQUET, null);
    try (EqualityDeleteWriter<Record> closing = writer) {
      GenericRecord key = GenericRecord.create(keySchema);
      for (Record row : rows) {
        key.setField(ORDER_KEY, row.getField(ORDER_KEY));
        key.setField(LINE_NUMBER, row.getField(LINE_NUMBER));
        closing.write(key);
      }
    }
    return writer.toDeleteFile();
  }

  private static OutputFileFactory fileFactory(Table table) {
    return OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
        .format(FileFormat.PARQUET)
        .build();
  }

  private static BigDecimal cents(long cents) {
    return BigDecimal.valueOf(cents, 2);
  }
}

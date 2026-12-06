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

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;

/** The TPC-H lineitem table: schema, dbgen .tbl rows and Parquet writers. */
public final class Lineitem {
  public static final String ORDER_KEY = "l_orderkey";
  public static final String LINE_NUMBER = "l_linenumber";

  /** TPC-H lineitem; (l_orderkey, l_linenumber) is the primary key and the equality delete key. */
  public static final Schema SCHEMA =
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

  /** The delete key columns, as written in equality-delete files. */
  public static final Schema KEY_SCHEMA = SCHEMA.select(ORDER_KEY, LINE_NUMBER);

  private Lineitem() {}

  /** A row consumer that may fail with an IOException, as Iceberg writers do. */
  public interface RowSink {
    void accept(Record row) throws IOException;
  }

  /** Reads a dbgen .tbl file line by line; returns the number of rows read. */
  public static long forEachRow(InputFile file, RowSink sink) {
    long count = 0;
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(file.newStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          sink.accept(parse(line));
          count++;
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + file.location(), e);
    }
    return count;
  }

  /** Parses one dbgen .tbl lineitem line (fields separated by '|', with a trailing '|'). */
  public static Record parse(String line) {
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

  /** A Parquet data writer that rolls files at the table's write target size. */
  public static TaskWriter<Record> dataWriter(Table table) {
    long targetFileSize =
        PropertyUtil.propertyAsLong(
            table.properties(),
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);
    return new UnpartitionedWriter<>(
        PartitionSpec.unpartitioned(),
        FileFormat.PARQUET,
        new GenericAppenderFactory(table.schema(), table.spec()),
        fileFactory(table),
        table.io(),
        targetFileSize);
  }

  public static OutputFileFactory fileFactory(Table table) {
    return OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
        .format(FileFormat.PARQUET)
        .build();
  }
}

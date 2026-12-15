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

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Shared fixtures: a local catalog, small TPC-H lineitem inputs and table readers. */
final class BenchmarkFixtures {

  /** TPC-H lineitem, used by the tests to build and compare rows. */
  static final Schema LINEITEM =
      new Schema(
          Types.NestedField.required(1, "l_orderkey", Types.LongType.get()),
          Types.NestedField.required(2, "l_partkey", Types.LongType.get()),
          Types.NestedField.required(3, "l_suppkey", Types.LongType.get()),
          Types.NestedField.required(4, "l_linenumber", Types.IntegerType.get()),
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
          Types.NestedField.required(16, "l_comment", Types.StringType.get()));

  /** S0: orders 1 to 4, 10 rows. */
  static final List<String> S0_ROWS =
      List.of(
          tbl(1, 155190, 7706, 1, 17),
          tbl(1, 67310, 7311, 2, 36),
          tbl(1, 63700, 3701, 3, 8),
          tbl(2, 106170, 1191, 1, 38),
          tbl(3, 4297, 1798, 1, 45),
          tbl(3, 19036, 6540, 2, 49),
          tbl(3, 128449, 3474, 3, 27),
          tbl(4, 88035, 5560, 1, 30),
          tbl(4, 10950, 5951, 2, 2),
          tbl(4, 1869, 4370, 3, 28));

  static final List<String> SET1_RF1 =
      List.of(tbl(7, 182052, 9607, 1, 12), tbl(7, 145243, 7758, 2, 9));
  static final List<String> SET1_RF3 = List.of("1|1", "3|2", "4|3");
  static final List<String> SET2_RF1 = List.of(tbl(32, 82704, 7721, 1, 28));
  static final List<String> SET2_RF3 = List.of("2|1", "7|1");
  static final List<String> SET3_RF1 = List.of(tbl(33, 61336, 8855, 1, 31));
  static final List<String> SET3_RF3 = List.of("1|2", "32|1");

  private BenchmarkFixtures() {}

  /** One lineitem line in dbgen .tbl format. */
  static String tbl(long orderKey, long partKey, long suppKey, int lineNumber, int quantity) {
    BigDecimal qty = BigDecimal.valueOf(quantity).setScale(2);
    BigDecimal price = qty.multiply(new BigDecimal("1000.00")).setScale(2);
    return String.join(
            "|",
            String.valueOf(orderKey),
            String.valueOf(partKey),
            String.valueOf(suppKey),
            String.valueOf(lineNumber),
            qty.toPlainString(),
            price.toPlainString(),
            "0.04",
            "0.02",
            "N",
            "O",
            "1996-03-13",
            "1996-02-12",
            "1996-03-22",
            "DELIVER IN PERSON",
            "TRUCK",
            "original comment")
        + "|";
  }

  static HadoopCatalog catalog(Path warehouse) {
    return new HadoopCatalog(new Configuration(), warehouse.toUri().toString());
  }

  static InputFile write(Path dir, String name, List<String> lines) {
    try {
      Path file = dir.resolve(name);
      Files.write(file, lines, StandardCharsets.UTF_8);
      return org.apache.iceberg.Files.localInput(file.toFile());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static CdcSet set(Path dir, int k, List<String> rf1, List<String> rf3) {
    return new CdcSet(write(dir, "rf1-" + k + ".tbl", rf1), write(dir, "rf3-" + k + ".tbl", rf3));
  }

  /** Sets 1 to 3 of the fixtures; any other set is not prepared. */
  static InputSets threeSets(Path dir) {
    List<CdcSet> sets =
        List.of(
            set(dir, 1, SET1_RF1, SET1_RF3),
            set(dir, 2, SET2_RF1, SET2_RF3),
            set(dir, 3, SET3_RF1, SET3_RF3));
    return k -> k >= 1 && k <= sets.size() ? Optional.of(sets.get(k - 1)) : Optional.empty();
  }

  /** Current rows with deletes applied, sorted by (l_orderkey, l_linenumber). */
  static List<Record> rows(Table table) {
    table.refresh();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      List<Record> rows = toList(records);
      rows.sort(
          Comparator.comparing((Record r) -> (Long) r.getField("l_orderkey"))
              .thenComparing(r -> (Integer) r.getField("l_linenumber")));
      return rows;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static Record row(Table table, long orderKey, int lineNumber) {
    return rows(table).stream()
        .filter(r -> r.getField("l_orderkey").equals(orderKey))
        .filter(r -> r.getField("l_linenumber").equals(lineNumber))
        .findFirst()
        .orElseThrow();
  }

  static List<Snapshot> snapshots(Table table) {
    table.refresh();
    return toList(table.snapshots());
  }

  /** A lineitem record with the given keys, part key and set values. */
  static Record lineitem(long orderKey, int lineNumber, long partKey) {
    GenericRecord r = GenericRecord.create(LINEITEM);
    r.setField("l_orderkey", orderKey);
    r.setField("l_partkey", partKey);
    r.setField("l_suppkey", 7706L);
    r.setField("l_linenumber", lineNumber);
    r.setField("l_quantity", new BigDecimal("17.00"));
    r.setField("l_extendedprice", new BigDecimal("21168.23"));
    r.setField("l_discount", new BigDecimal("0.04"));
    r.setField("l_tax", new BigDecimal("0.02"));
    r.setField("l_returnflag", "N");
    r.setField("l_linestatus", "O");
    r.setField("l_shipdate", LocalDate.of(1996, 3, 13));
    r.setField("l_commitdate", LocalDate.of(1996, 2, 12));
    r.setField("l_receiptdate", LocalDate.of(1996, 3, 22));
    r.setField("l_shipinstruct", "DELIVER IN PERSON");
    r.setField("l_shipmode", "TRUCK");
    r.setField("l_comment", "original comment");
    return r;
  }

  static String resource(String name) {
    try {
      return new String(
          BenchmarkFixtures.class.getResourceAsStream("/" + name).readAllBytes(),
          StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Parses one dbgen .tbl lineitem line. */
  static Record parse(String line) {
    String[] f = line.split("\\|");
    GenericRecord r = GenericRecord.create(LINEITEM);
    r.setField("l_orderkey", Long.parseLong(f[0]));
    r.setField("l_partkey", Long.parseLong(f[1]));
    r.setField("l_suppkey", Long.parseLong(f[2]));
    r.setField("l_linenumber", Integer.parseInt(f[3]));
    r.setField("l_quantity", new BigDecimal(f[4]));
    r.setField("l_extendedprice", new BigDecimal(f[5]));
    r.setField("l_discount", new BigDecimal(f[6]));
    r.setField("l_tax", new BigDecimal(f[7]));
    r.setField("l_returnflag", f[8]);
    r.setField("l_linestatus", f[9]);
    r.setField("l_shipdate", LocalDate.parse(f[10]));
    r.setField("l_commitdate", LocalDate.parse(f[11]));
    r.setField("l_receiptdate", LocalDate.parse(f[12]));
    r.setField("l_shipinstruct", f[13]);
    r.setField("l_shipmode", f[14]);
    r.setField("l_comment", f[15]);
    return r;
  }

  /**
   * Creates the lineitem table and commits S0 directly, without the loader, so tests of other steps
   * do not depend on it.
   */
  static Table createS0Table(HadoopCatalog catalog, TableIdentifier id) {
    Schema schema = new Schema(LINEITEM.columns(), Set.of(1, 4));
    Table table =
        catalog.createTable(
            id, schema, PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "2"));
    List<Record> rows = S0_ROWS.stream().map(BenchmarkFixtures::parse).collect(Collectors.toList());
    table
        .newAppend()
        .appendFile(writeDataFile(table, rows))
        .set(SnapshotKeys.S0_ROW_COUNT, String.valueOf(rows.size()))
        .commit();
    return table;
  }

  /** Commits an append that records set k, as an ingestion snapshot would. */
  static void commitSetMarker(Table table, int k, List<String> rf1) {
    table
        .newAppend()
        .appendFile(
            writeDataFile(
                table, rf1.stream().map(BenchmarkFixtures::parse).collect(Collectors.toList())))
        .set(SnapshotKeys.SET_NUMBER, String.valueOf(k))
        .commit();
  }

  /**
   * Rewrites all current data files into one, keeping the starting data sequence number, as Fusion
   * and Spark rewrite_data_files do. The snapshot has no set key.
   */
  static void rewriteAll(Table table) {
    table.refresh();
    List<DataFile> all = new ArrayList<>();
    try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(t -> all.add(t.file()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    long sequence = table.currentSnapshot().sequenceNumber();
    DataFile merged = writeDataFile(table, rows(table));
    table
        .newRewrite()
        .rewriteFiles(new java.util.HashSet<>(all), Set.of(merged))
        .dataSequenceNumber(sequence)
        .commit();
  }

  static DataFile writeDataFile(Table table, List<Record> rows) {
    try {
      String location = table.location() + "/data/fixture-" + UUID.randomUUID() + ".parquet";
      return FileHelpers.writeDataFile(table, table.io().newOutputFile(location), rows);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static <T> List<T> toList(Iterable<T> items) {
    List<T> list = new ArrayList<>();
    items.forEach(list::add);
    return list;
  }
}

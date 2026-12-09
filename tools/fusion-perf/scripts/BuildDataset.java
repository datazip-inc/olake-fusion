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

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;

import java.io.BufferedReader;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Writes a perf dataset straight to its destination: an Iceberg table at {@code --location} holding
 * S0 (one append) and CDC sets 1..n (one row delta each: RF1 inserts, RF3 updates as an equality
 * delete plus the updated rows). Run by {@code build_dataset.sh}, by hand; not part of the perf tool
 * or of CI.
 *
 * <p>No catalog: the table's current metadata location is kept in memory, the way Iceberg's
 * InMemoryCatalog does (whose 1.7.2 version cannot write to S3), and printed at the end. CI
 * registers the table from that metadata file (repository variables {@code PERF_DATASET_METADATA}
 * and {@code PERF_DATASET_SNAPSHOT_ID}).
 *
 * <pre>
 *   java -cp CLASSPATH BuildDataset.java --inputs DIR --location s3://bucket/datasets/ID/ --sets N
 *       [--region R] [--s3-endpoint URL] [--property key=value ...]
 * </pre>
 *
 * <p>{@code --inputs} is the output of {@code prepare_inputs.py}. The destination must be empty.
 * S3 credentials come from the AWS default chain; {@code --s3-endpoint} is for MinIO.
 */
public final class BuildDataset {
  static final String ORDER_KEY = "l_orderkey";
  static final String LINE_NUMBER = "l_linenumber";

  /** TPC-H lineitem; (l_orderkey, l_linenumber) is the primary key and the equality delete key. */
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

  /**
   * Fusion's maintenance off. CI's run tables are registered from this metadata and commit under
   * this location, so snapshot expiry or orphan cleaning there would delete the dataset's files. CI
   * refuses a dataset without these (perf tool: TableSetup.MAINTENANCE_OFF).
   */
  static final Map<String, String> MAINTENANCE_OFF =
      Map.of(
          "snapshot-expire.enabled", "false",
          "clean-orphan-file.enabled", "false",
          "clean-dangling-delete-files.enabled", "false",
          "data-expire.enabled", "false");

  /** Snapshot summary keys: the set number of a CDC set's commit, and S0's row count. */
  static final String SET_NUMBER = "perf.set-number";

  static final String S0_ROW_COUNT = "perf.s0.row-count";

  private BuildDataset() {}

  public static void main(String[] args) throws IOException {
    Map<String, String> options = new HashMap<>();
    Map<String, String> properties = new LinkedHashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (!args[i].startsWith("--") || i + 1 >= args.length) {
        fail("unknown argument: " + args[i]);
      }
      String key = args[i].substring(2);
      String value = args[++i];
      if (key.equals("property")) {
        int eq = value.indexOf('=');
        if (eq <= 0) {
          fail("--property needs key=value, got " + value);
        }
        properties.put(value.substring(0, eq), value.substring(eq + 1));
      } else {
        options.put(key, value);
      }
    }
    Path inputs = Path.of(require(options, "inputs"));
    String location = require(options, "location").replaceAll("/+$", "");
    int sets = Integer.parseInt(require(options, "sets"));
    if (sets < 1) {
      fail("--sets must be at least 1");
    }

    try (FileIO io = s3(options.get("s3-endpoint"), options.getOrDefault("region", "us-east-1"))) {
      requireEmpty(io, location + "/");
      Table table = create(io, location, properties);
      long s0 = loadS0(table, inputs.resolve("lineitem.tbl"));
      System.err.println("S0 committed: snapshot " + s0);
      long sn = s0;
      for (int k = 1; k <= sets; k++) {
        sn =
            applySet(
                table,
                k,
                inputs.resolve("rf1/set-" + k + ".tbl"),
                inputs.resolve("rf3/set-" + k + ".tbl"));
        System.err.println("set " + k + " of " + sets + " committed: snapshot " + sn);
      }
      // The repository variables CI reads; build_dataset.sh and the test parse these two lines.
      PointerOperations ops = (PointerOperations) ((BaseTable) table).operations();
      System.out.println("PERF_DATASET_METADATA=" + ops.currentMetadataLocation());
      System.out.println("PERF_DATASET_SNAPSHOT_ID=" + sn);
    }
  }

  /** S3FileIO: AWS S3, or an S3-compatible endpoint (MinIO) with path-style access. */
  static FileIO s3(String endpoint, String region) {
    Map<String, String> properties = new HashMap<>();
    if (endpoint != null && !endpoint.isEmpty()) {
      properties.put("s3.endpoint", endpoint);
      properties.put("s3.path-style-access", "true");
    }
    properties.put("client.region", region);
    properties.put("http-client.type", "urlconnection");
    return CatalogUtil.loadFileIO("org.apache.iceberg.aws.s3.S3FileIO", properties, null);
  }

  /** Refuses a destination that holds any file: a dataset is written once, under a new id. */
  static void requireEmpty(FileIO io, String prefix) {
    if (!(io instanceof SupportsPrefixOperations)) {
      fail(io.getClass().getName() + " cannot list " + prefix);
    }
    if (((SupportsPrefixOperations) io).listPrefix(prefix).iterator().hasNext()) {
      fail(prefix + " is not empty; write each dataset to a new location");
    }
  }

  /** Creates the unpartitioned format v2 lineitem table at {@code location}. */
  static Table create(FileIO io, String location, Map<String, String> extra) {
    Map<String, String> properties = new HashMap<>(MAINTENANCE_OFF);
    properties.putAll(extra);
    properties.put(TableProperties.FORMAT_VERSION, "2");
    PointerOperations ops = new PointerOperations(io);
    ops.commit(
        null,
        TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), location, properties));
    return new BaseTable(ops, "perf_dataset");
  }

  /** Commits S0 from a dbgen lineitem file as one append. */
  static long loadS0(Table table, Path lineitem) throws IOException {
    TaskWriter<Record> writer = dataWriter(table);
    long rows = 0;
    try (BufferedReader reader = Files.newBufferedReader(lineitem, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          writer.write(parse(line));
          rows++;
        }
      }
    } catch (IOException | RuntimeException e) {
      writer.abort();
      throw e;
    }
    AppendFiles append = table.newAppend();
    for (DataFile file : writer.dataFiles()) {
      append.appendFile(file);
    }
    append.set(S0_ROW_COUNT, String.valueOf(rows)).commit();
    return table.currentSnapshot().snapshotId();
  }

  /**
   * Commits CDC set {@code k} as one row delta: the RF1 rows, the RF3-updated copies of the current
   * rows whose key is listed (missing keys are skipped), and one equality-delete file for those
   * keys.
   */
  static long applySet(Table table, int k, Path rf1, Path rf3) throws IOException {
    table.refresh();
    List<Record> current = currentRows(table, readKeys(rf3));
    TaskWriter<Record> inserts = dataWriter(table);
    TaskWriter<Record> updates = dataWriter(table);
    DeleteFile deletes = null;
    try (BufferedReader reader = Files.newBufferedReader(rf1, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          inserts.write(parse(line));
        }
      }
      for (Record row : current) {
        updates.write(rf3Update(row, k));
      }
      if (!current.isEmpty()) {
        deletes = writeDeletes(table, current);
      }
    } catch (IOException | RuntimeException e) {
      inserts.abort();
      updates.abort();
      throw e;
    }
    RowDelta delta = table.newRowDelta();
    for (DataFile file : inserts.dataFiles()) {
      delta.addRows(file);
    }
    for (DataFile file : updates.dataFiles()) {
      delta.addRows(file);
    }
    if (deletes != null) {
      delta.addDeletes(deletes);
    }
    delta.set(SET_NUMBER, String.valueOf(k)).commit();
    return table.currentSnapshot().snapshotId();
  }

  /** RF3 keys: one "l_orderkey|l_linenumber" pair per line. */
  static Map<Long, Set<Integer>> readKeys(Path file) throws IOException {
    Map<Long, Set<Integer>> keys = new HashMap<>();
    for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
      if (!line.isEmpty()) {
        String[] pair = line.split("\\|");
        keys.computeIfAbsent(Long.parseLong(pair[0]), any -> new HashSet<>())
            .add(Integer.parseInt(pair[1]));
      }
    }
    return keys;
  }

  /** Current rows (deletes applied) whose (l_orderkey, l_linenumber) is a key. */
  static List<Record> currentRows(Table table, Map<Long, Set<Integer>> keys) throws IOException {
    List<Record> rows = new ArrayList<>();
    if (keys.isEmpty()) {
      return rows;
    }
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table)
            .where(Expressions.in(ORDER_KEY, keys.keySet().toArray()))
            .build()) {
      for (Record row : records) {
        Set<Integer> lines = keys.get((Long) row.getField(ORDER_KEY));
        if (lines != null && lines.contains((Integer) row.getField(LINE_NUMBER))) {
          rows.add(row.copy());
        }
      }
    }
    return rows;
  }

  /** One Parquet equality-delete file on (l_orderkey, l_linenumber) for the replaced rows. */
  static DeleteFile writeDeletes(Table table, List<Record> rows) throws IOException {
    Schema keySchema = table.schema().select(ORDER_KEY, LINE_NUMBER);
    int[] keyIds = keySchema.columns().stream().mapToInt(Types.NestedField::fieldId).toArray();
    GenericAppenderFactory factory =
        new GenericAppenderFactory(table.schema(), table.spec(), keyIds, keySchema, null);
    EqualityDeleteWriter<Record> writer =
        factory.newEqDeleteWriter(fileFactory(table).newOutputFile(), FileFormat.PARQUET, null);
    try (EqualityDeleteWriter<Record> closing = writer) {
      for (Record row : rows) {
        GenericRecord key = GenericRecord.create(keySchema);
        key.setField(ORDER_KEY, row.getField(ORDER_KEY));
        key.setField(LINE_NUMBER, row.getField(LINE_NUMBER));
        closing.write(key);
      }
    }
    return writer.toDeleteFile();
  }

  /** The RF3 update of a row for set k: a copy with deterministic new values. */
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

  /** A Parquet data writer that rolls files at the table's write target size. */
  static TaskWriter<Record> dataWriter(Table table) {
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

  static OutputFileFactory fileFactory(Table table) {
    return OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
        .format(FileFormat.PARQUET)
        .build();
  }

  private static BigDecimal cents(long cents) {
    return BigDecimal.valueOf(cents, 2);
  }

  private static String require(Map<String, String> options, String key) {
    String value = options.get(key);
    if (value == null || value.isEmpty()) {
      fail("--" + key + " is required");
    }
    return value;
  }

  private static void fail(String message) {
    System.err.println("BuildDataset: " + message);
    System.exit(2);
  }

  /**
   * The table's only pointer: the current metadata file location, in memory. Each commit writes the
   * next {@code vN.metadata.json} under the table location; nothing else records it.
   */
  static final class PointerOperations extends BaseMetastoreTableOperations {
    private final FileIO io;
    private String metadataLocation;

    PointerOperations(FileIO io) {
      this.io = io;
    }

    @Override
    protected String tableName() {
      return "perf_dataset";
    }

    @Override
    public FileIO io() {
      return io;
    }

    @Override
    protected void doRefresh() {
      refreshFromMetadataLocation(metadataLocation);
    }

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
      metadataLocation = writeNewMetadataIfRequired(base == null, metadata);
    }
  }
}

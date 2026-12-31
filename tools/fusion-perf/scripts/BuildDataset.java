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
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.types.Types;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Writes a perf dataset straight to its destination: an Iceberg table at {@code --location} with
 * two snapshots. S0 is the bulk load of TPC-H lineitem (dbgen output) as target-size and
 * undersized data files; S1 is one CDC commit of RF3 updates. Sn is S1, the snapshot every run
 * compacts. Run by {@code build_dataset.sh}, by hand; not part of the perf tool or of CI.
 *
 * <p>Every change in S1 is an RF3 update: the current row is deleted and its new version (RF3's
 * deterministic new values, {@link #rf3Update}) is inserted. The rows to update are picked with
 * RF3's key formula, evenly strided rows from an offset of {@code k * 7919}; the delete is a
 * position delete or an equality delete. For Fusion's target size of 512 MB (fragments under 64
 * MB, undersized files from 64 to 384 MB), Sn holds:
 *
 * <table>
 *   <tr><th>Part</th><th>Amount</th><th>Run that should fix it</th></tr>
 *   <tr><td>target-size files, 512 MB (S0)</td><td>10 % of the data files</td><td>Full</td></tr>
 *   <tr><td>undersized files, 128 MB (S0)</td><td>55 % of the data files</td><td>Medium</td></tr>
 *   <tr><td>fragments: the updated rows' new versions (S1)</td><td>35 % of the data files</td>
 *       <td>Lite</td></tr>
 *   <tr><td>updates by equality delete on (l_orderkey, l_linenumber), over all of S0</td>
 *       <td>2 % of S0's rows, one file</td><td>Lite turns them into position deletes</td></tr>
 *   <tr><td>updates by position delete, 20 % of each of 20 % of the target-size files</td>
 *       <td>one file per data file</td><td>Medium (more than 10 % of the file deleted)</td></tr>
 *   <tr><td>updates by position delete, 3 % of every other S0 file</td>
 *       <td>one file per data file</td><td>Full only</td></tr>
 * </table>
 *
 * <p>File sizes are set in rows, from {@code --rows-per-mib} (measured: about 38,000 lineitem rows
 * per MiB of Parquet). The number of files follows from the dbgen row count so the shares hold at
 * any scale factor (SF 100: 128 files); S0 takes the dbgen rows the files need, in file order, and
 * leaves the last few. A row is updated at most once: the equality picks are strided over the rows
 * no position delete picks. Everything is deterministic.
 *
 * <p>{@code --resume} continues a build that stopped before S0 was committed: it reuses the S0 data
 * files already at the destination (matched by row count, in the order they were written) and the
 * table's first metadata file, and writes the rest. Files of the stopped build it cannot reuse are
 * listed, not deleted.
 *
 * <p>No catalog: the table's current metadata location is kept in memory, the way Iceberg's
 * InMemoryCatalog does (whose 1.7.2 version cannot write to S3), and printed at the end. CI
 * registers the table from that metadata file (repository variables {@code PERF_DATASET_METADATA}
 * and {@code PERF_DATASET_SNAPSHOT_ID}).
 *
 * <pre>
 *   java -cp CLASSPATH BuildDataset.java --s0 lineitem.tbl --location s3://bucket/datasets/ID/
 *       [--region R] [--s3-endpoint URL] [--rows-per-mib N] [--resume true]
 *       [--property key=value ...]
 * </pre>
 *
 * <p>Without {@code --resume} the destination must be empty. S3 credentials come from the AWS
 * default chain; {@code --s3-endpoint} is for MinIO.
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

  /** Snapshot summary key: S0's row count. */
  static final String S0_ROW_COUNT = "perf.s0.row-count";

  /** The CDC set S1 is: RF3's set number, in its offset and in the updated rows' values. */
  static final int SET = 1;

  /** RF3's key formula offset step (prepare_inputs.py of the CDC sets). */
  static final long OFFSET_STEP = 7919;

  /** Lineitem rows per MiB of Parquet (Iceberg 1.7.2 defaults), measured on dbgen data. */
  static final int ROWS_PER_MIB = 38_000;

  static final int UNDERSIZED_MIB = 128;
  static final int TARGET_MIB = 512;
  static final double UNDERSIZED_SHARE = 0.55;
  static final double TARGET_SHARE = 0.10;

  /** Share of S0's rows updated by equality delete. */
  static final double EQUALITY_UPDATE_SHARE = 0.02;

  /** Share of the target-size files with heavy position deletes, and the share of rows in each. */
  static final double HEAVY_FILE_SHARE = 0.20;

  static final double HEAVY_POSITION_SHARE = 0.20;

  /** Share of rows updated by position delete in every other S0 file. */
  static final double LIGHT_POSITION_SHARE = 0.03;

  /** The size class of a data file. */
  enum Kind {
    TARGET,
    UNDERSIZED
  }

  /**
   * One S0 data file: its class, rows, and the rows RF3's formula picks in it for position
   * deletes: {@code picks} rows, {@code stride} apart, from {@code offset}.
   */
  static final class PlannedFile {
    final Kind kind;
    final long rows;
    final long picks;
    final long stride;
    final long offset;

    PlannedFile(Kind kind, long rows, double positionShare, int index) {
      this.kind = kind;
      this.rows = rows;
      this.picks = (long) Math.floor(rows * positionShare);
      this.stride = picks == 0 ? 1 : rows / picks;
      this.offset = ((index + 1) * OFFSET_STEP) % rows;
    }

    boolean picked(long pos) {
      return picks > 0 && Strided.picked(pos, rows, picks, stride, offset);
    }
  }

  /** The plan: S0's data files and the number of fragments the updated rows are written to. */
  static final class Plan {
    final List<PlannedFile> s0 = new ArrayList<>();
    long s0Rows;
    long positionUpdates;
    long equalityUpdates;
    int fragments;
  }

  /** RF3's key formula: {@code picks} of {@code n} items, {@code stride} apart from {@code offset}. */
  static final class Strided {
    static boolean picked(long index, long n, long picks, long stride, long offset) {
      long d = Math.floorMod(index - offset, n);
      return d % stride == 0 && d / stride < picks;
    }
  }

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
    Path s0 = Path.of(require(options, "s0"));
    String location = require(options, "location").replaceAll("/+$", "");
    boolean resume = Boolean.parseBoolean(options.getOrDefault("resume", "false"));
    int rowsPerMib =
        Integer.parseInt(options.getOrDefault("rows-per-mib", String.valueOf(ROWS_PER_MIB)));
    if (rowsPerMib < 1) {
      fail("--rows-per-mib must be at least 1");
    }

    Plan plan = plan(countLines(s0), rowsPerMib);
    long targets = plan.s0.stream().filter(file -> file.kind == Kind.TARGET).count();
    System.err.printf(
        "S0: %d rows in %d target-size and %d undersized files; S1: %d RF3 updates (%d by"
            + " position delete, %d by equality delete) in %d fragments%n",
        plan.s0Rows,
        targets,
        plan.s0.size() - targets,
        plan.positionUpdates + plan.equalityUpdates,
        plan.positionUpdates,
        plan.equalityUpdates,
        plan.fragments);
    properties.put("perf.rows-per-mib", String.valueOf(rowsPerMib));
    properties.put(
        "perf.layout",
        String.format(
            "S0: target %d MiB %.0f%%, undersized %d MiB %.0f%% of files; S1: RF3 updates, %.0f%%"
                + " of S0 rows by equality delete, %.0f%% of rows in %.0f%% of target files and"
                + " %.0f%% in the others by position delete, new versions in fragments",
            TARGET_MIB,
            TARGET_SHARE * 100,
            UNDERSIZED_MIB,
            UNDERSIZED_SHARE * 100,
            EQUALITY_UPDATE_SHARE * 100,
            HEAVY_POSITION_SHARE * 100,
            HEAVY_FILE_SHARE * 100,
            LIGHT_POSITION_SHARE * 100));

    try (FileIO io = s3(options.get("s3-endpoint"), options.getOrDefault("region", "us-east-1"))) {
      Table table;
      List<DataFile> reused = new ArrayList<>();
      if (resume) {
        table = open(io, location);
        UpdateProperties update = table.updateProperties();
        properties.forEach(update::set);
        update.commit();
        reused = reusableDataFiles(table, io, location, plan);
      } else {
        requireEmpty(io, location + "/");
        table = create(io, location, properties);
      }
      long sn = write(table, s0, plan, reused);
      // The repository variables CI reads; build_dataset.sh and the test parse these two lines.
      PointerOperations ops = (PointerOperations) ((BaseTable) table).operations();
      System.out.println("PERF_DATASET_METADATA=" + ops.currentMetadataLocation());
      System.out.println("PERF_DATASET_SNAPSHOT_ID=" + sn);
    }
  }

  /**
   * S0's files for {@code rows} dbgen rows, and the fragments: as many files as the shares and
   * sizes allow, target-size files first.
   */
  static Plan plan(long rows, int rowsPerMib) {
    long targetRows = (long) TARGET_MIB * rowsPerMib;
    long undersizedRows = (long) UNDERSIZED_MIB * rowsPerMib;
    long files = (long) (rows / (TARGET_SHARE * targetRows + UNDERSIZED_SHARE * undersizedRows));
    long targets = 0;
    long undersized = 0;
    for (; files > 0; files--) {
      targets = Math.round(files * TARGET_SHARE);
      undersized = Math.round(files * UNDERSIZED_SHARE);
      if (targets * targetRows + undersized * undersizedRows <= rows) {
        break;
      }
    }
    int fragments = (int) (files - targets - undersized);
    if (targets < 1 || undersized < 1 || fragments < 1) {
      fail(rows + " rows are too few for the layout at " + rowsPerMib + " rows per MiB");
    }
    Plan plan = new Plan();
    long heavy = Math.round(targets * HEAVY_FILE_SHARE);
    for (int i = 0; i < targets; i++) {
      // heavy files spread evenly over the target-size files: i * heavy / targets steps up
      boolean isHeavy = (i + 1) * heavy / targets > i * heavy / targets;
      double share = isHeavy ? HEAVY_POSITION_SHARE : LIGHT_POSITION_SHARE;
      plan.s0.add(new PlannedFile(Kind.TARGET, targetRows, share, i));
    }
    for (long i = 0; i < undersized; i++) {
      plan.s0.add(
          new PlannedFile(
              Kind.UNDERSIZED, undersizedRows, LIGHT_POSITION_SHARE, plan.s0.size()));
    }
    plan.s0Rows = targets * targetRows + undersized * undersizedRows;
    plan.positionUpdates = plan.s0.stream().mapToLong(file -> file.picks).sum();
    plan.equalityUpdates = (long) Math.floor(plan.s0Rows * EQUALITY_UPDATE_SHARE);
    plan.fragments = fragments;
    return plan;
  }

  /**
   * Commits S0 (the bulk load, one append) and S1 (one row delta: the updated rows' new versions in
   * fragments, a position-delete file per S0 file and one equality-delete file) and returns S1's
   * snapshot id. {@code reused} are S0's first data files, already written.
   */
  static long write(Table table, Path s0, Plan plan, List<DataFile> reused) throws IOException {
    OutputFileFactory files = fileFactory(table);
    GenericAppenderFactory appenders = new GenericAppenderFactory(table.schema(), table.spec());
    long survivors = plan.s0Rows - plan.positionUpdates;
    long equalityStride = Math.max(1, survivors / Math.max(1, plan.equalityUpdates));
    long equalityOffset = (SET * OFFSET_STEP) % survivors;
    Fragments fragments =
        new Fragments(
            appenders, files, plan.positionUpdates + plan.equalityUpdates, plan.fragments);
    List<DataFile> s0Files = new ArrayList<>();
    List<DeleteFile> deleteFiles = new ArrayList<>();
    long[] equalityKeys = new long[(int) plan.equalityUpdates];
    int equalityCount = 0;
    long survivor = 0;
    try (BufferedReader reader = Files.newBufferedReader(s0, StandardCharsets.UTF_8)) {
      for (int i = 0; i < plan.s0.size(); i++) {
        PlannedFile planned = plan.s0.get(i);
        boolean write = i >= reused.size();
        String path;
        DataWriter<Record> writer = null;
        if (write) {
          EncryptedOutputFile output = files.newOutputFile();
          path = output.encryptingOutputFile().location();
          writer = appenders.newDataWriter(output, FileFormat.PARQUET, null);
        } else {
          path = reused.get(i).path().toString();
        }
        try {
          for (long pos = 0; pos < planned.rows; pos++) {
            String line = nextLine(reader, s0);
            boolean byPosition = planned.picked(pos);
            boolean byEquality =
                !byPosition
                    && Strided.picked(
                        survivor++,
                        survivors,
                        plan.equalityUpdates,
                        equalityStride,
                        equalityOffset);
            Record row = write || byPosition || byEquality ? parse(line) : null;
            if (write) {
              writer.write(row);
            }
            if (byPosition || byEquality) {
              fragments.write(rf3Update(row, SET));
            }
            if (byEquality) {
              equalityKeys[equalityCount++] = key(row);
            }
          }
        } finally {
          if (writer != null) {
            writer.close();
          }
        }
        DataFile dataFile = write ? writer.toDataFile() : reused.get(i);
        s0Files.add(dataFile);
        DeleteFile positions = writePositionDeletes(table, files, path, planned);
        if (positions != null) {
          deleteFiles.add(positions);
        }
        System.err.printf(
            "data file %d of %d %s: %s, %d rows, %.1f MiB%n",
            i + 1,
            plan.s0.size(),
            write ? "written" : "reused",
            planned.kind.name().toLowerCase(),
            planned.rows,
            dataFile.fileSizeInBytes() / 1048576.0);
      }
    }
    List<DataFile> newVersions = fragments.close();

    AppendFiles append = table.newAppend();
    s0Files.forEach(append::appendFile);
    append.set(S0_ROW_COUNT, String.valueOf(plan.s0Rows)).commit();
    System.err.println("S0 committed: snapshot " + table.currentSnapshot().snapshotId());

    deleteFiles.add(writeEqualityDeletes(table, files, equalityKeys, equalityCount));
    RowDelta delta = table.newRowDelta();
    newVersions.forEach(delta::addRows);
    deleteFiles.forEach(delta::addDeletes);
    delta
        .set("perf.rf3-set", String.valueOf(SET))
        .set("perf.updated-by-equality-delete", String.valueOf(equalityCount))
        .set("perf.updated-by-position-delete", String.valueOf(plan.positionUpdates))
        .commit();
    long s1 = table.currentSnapshot().snapshotId();
    System.err.printf(
        "S1 committed: snapshot %d (%d rows updated by equality delete, %d by position delete,"
            + " %d fragments)%n",
        s1, equalityCount, plan.positionUpdates, newVersions.size());
    return s1;
  }

  /** The updated rows' new versions, written in order into {@code count} files of equal rows. */
  static final class Fragments {
    private final GenericAppenderFactory appenders;
    private final OutputFileFactory files;
    private final long total;
    private final int count;
    private final List<DataFile> written = new ArrayList<>();
    private DataWriter<Record> writer;
    private long rowsInFile;

    Fragments(GenericAppenderFactory appenders, OutputFileFactory files, long total, int count) {
      this.appenders = appenders;
      this.files = files;
      this.total = total;
      this.count = count;
    }

    void write(Record row) throws IOException {
      if (writer == null) {
        writer = appenders.newDataWriter(files.newOutputFile(), FileFormat.PARQUET, null);
        rowsInFile = 0;
      }
      writer.write(row);
      rowsInFile++;
      int index = written.size();
      long rowsForFile = total / count + (index < total % count ? 1 : 0);
      if (rowsInFile == rowsForFile && index < count - 1) {
        finish();
      }
    }

    List<DataFile> close() throws IOException {
      if (writer != null) {
        finish();
      }
      return written;
    }

    private void finish() throws IOException {
      writer.close();
      written.add(writer.toDataFile());
      writer = null;
    }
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

  /** (l_orderkey, l_linenumber) as one long; TPC-H line numbers are 1 to 7. */
  static long key(Record row) {
    return (Long) row.getField(ORDER_KEY) * 8 + (Integer) row.getField(LINE_NUMBER);
  }

  /**
   * The position-delete file for one S0 file, or null when it picks no row. Written with the
   * position-delete metrics (full bounds on file_path), as Iceberg's writer factories do, so a scan
   * gives each data file only its own delete file; GenericAppenderFactory would truncate the path
   * bounds and give every data file every delete file.
   */
  static DeleteFile writePositionDeletes(
      Table table, OutputFileFactory files, String path, PlannedFile planned) throws IOException {
    if (planned.picks == 0) {
      return null;
    }
    EncryptedOutputFile output = files.newOutputFile();
    PositionDeleteWriter<Record> writer =
        Parquet.writeDeletes(output.encryptingOutputFile())
            .createWriterFunc(GenericParquetWriter::buildWriter)
            .withSpec(table.spec())
            .withKeyMetadata(output.keyMetadata())
            .metricsConfig(MetricsConfig.forPositionDelete(table))
            .buildPositionWriter();
    try (PositionDeleteWriter<Record> closing = writer) {
      PositionDelete<Record> delete = PositionDelete.create();
      for (long pos = 0; pos < planned.rows; pos++) {
        if (planned.picked(pos)) {
          closing.write(delete.set(path, pos, null));
        }
      }
    }
    return writer.toDeleteFile();
  }

  /** One Parquet equality-delete file on (l_orderkey, l_linenumber) for the picked keys. */
  static DeleteFile writeEqualityDeletes(
      Table table, OutputFileFactory files, long[] keys, int count) throws IOException {
    Schema keySchema = table.schema().select(ORDER_KEY, LINE_NUMBER);
    int[] keyIds = keySchema.columns().stream().mapToInt(Types.NestedField::fieldId).toArray();
    GenericAppenderFactory factory =
        new GenericAppenderFactory(table.schema(), table.spec(), keyIds, keySchema, null);
    EqualityDeleteWriter<Record> writer =
        factory.newEqDeleteWriter(files.newOutputFile(), FileFormat.PARQUET, null);
    try (EqualityDeleteWriter<Record> closing = writer) {
      GenericRecord record = GenericRecord.create(keySchema);
      for (int i = 0; i < count; i++) {
        record.setField(ORDER_KEY, keys[i] / 8);
        record.setField(LINE_NUMBER, (int) (keys[i] % 8));
        closing.write(record);
      }
    }
    return writer.toDeleteFile();
  }

  /** The next non-empty line of the dbgen file. */
  static String nextLine(BufferedReader reader, Path s0) throws IOException {
    String line = reader.readLine();
    while (line != null && line.isEmpty()) {
      line = reader.readLine();
    }
    if (line == null) {
      fail(s0 + " has fewer rows than the plan needs");
    }
    return line;
  }

  /** Non-empty lines of the dbgen file: its row count, needed before the files are planned. */
  static long countLines(Path file) throws IOException {
    long lines = 0;
    boolean empty = true;
    byte[] buffer = new byte[1 << 20];
    try (InputStream in = Files.newInputStream(file)) {
      int n;
      while ((n = in.read(buffer)) > 0) {
        for (int i = 0; i < n; i++) {
          if (buffer[i] == '\n') {
            if (!empty) {
              lines++;
            }
            empty = true;
          } else {
            empty = false;
          }
        }
      }
    }
    return empty ? lines : lines + 1;
  }

  /** The table of a stopped build: its only metadata file, with no snapshot. */
  static Table open(FileIO io, String location) {
    List<String> metadata = new ArrayList<>();
    for (FileInfo file : list(io, location + "/metadata/")) {
      if (file.location().endsWith(".metadata.json")) {
        metadata.add(file.location());
      }
    }
    if (metadata.size() != 1) {
      fail("--resume needs exactly one metadata file under " + location + "/metadata/: " + metadata);
    }
    PointerOperations ops = new PointerOperations(io);
    ops.metadataLocation = metadata.get(0);
    Table table = new BaseTable(ops, "perf_dataset");
    table.refresh();
    if (table.currentSnapshot() != null) {
      fail("--resume: " + metadata.get(0) + " already has a snapshot");
    }
    return table;
  }

  /**
   * The stopped build's S0 data files, in the order they were written (the file counter at the end
   * of each name), as long as each has the rows the plan gives that position. Other files under
   * data/ (position deletes of an earlier layout, fragments) are listed and left alone.
   */
  static List<DataFile> reusableDataFiles(Table table, FileIO io, String location, Plan plan) {
    Pattern counter = Pattern.compile("-(\\d+)\\.parquet$");
    List<FileInfo> found = new ArrayList<>();
    for (FileInfo file : list(io, location + "/data/")) {
      if (counter.matcher(file.location()).find()) {
        found.add(file);
      }
    }
    found.sort(
        Comparator.comparingLong(
            (FileInfo file) -> {
              Matcher m = counter.matcher(file.location());
              m.find();
              return Long.parseLong(m.group(1));
            }));
    List<DataFile> reused = new ArrayList<>();
    List<String> skipped = new ArrayList<>();
    MetricsConfig metricsConfig = MetricsConfig.forTable(table);
    for (FileInfo file : found) {
      Metrics metrics =
          ParquetUtil.fileMetrics(io.newInputFile(file.location(), file.size()), metricsConfig);
      boolean isData = metrics.valueCounts() != null && metrics.valueCounts().containsKey(1);
      if (isData
          && reused.size() < plan.s0.size()
          && metrics.recordCount() == plan.s0.get(reused.size()).rows) {
        reused.add(
            DataFiles.builder(table.spec())
                .withPath(file.location())
                .withFileSizeInBytes(file.size())
                .withFormat(FileFormat.PARQUET)
                .withMetrics(metrics)
                .build());
      } else {
        skipped.add(file.location());
      }
    }
    System.err.printf(
        "resume: %d S0 data files reused; %d other files under data/ are not used (not deleted):%n",
        reused.size(), skipped.size());
    skipped.forEach(path -> System.err.println("  " + path));
    return reused;
  }

  static Iterable<FileInfo> list(FileIO io, String prefix) {
    if (!(io instanceof SupportsPrefixOperations)) {
      fail(io.getClass().getName() + " cannot list " + prefix);
    }
    return ((SupportsPrefixOperations) io).listPrefix(prefix);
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
    if (list(io, prefix).iterator().hasNext()) {
      fail(prefix + " is not empty; write each dataset to a new location, or pass --resume true");
    }
  }

  /** Creates the unpartitioned format v2 lineitem table at {@code location}. */
  static Table create(FileIO io, String location, Map<String, String> extra) {
    Map<String, String> properties = new HashMap<>(extra);
    properties.put(TableProperties.FORMAT_VERSION, "2");
    PointerOperations ops = new PointerOperations(io);
    ops.commit(
        null,
        TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), location, properties));
    return new BaseTable(ops, "perf_dataset");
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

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
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.TaskWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Writes the benchmark's inputs once, from dbgen output ({@code dbgen -s SF -T L} and {@code dbgen
 * -s SF -U SETS}):
 *
 * <ul>
 *   <li>S0: table {@code <namespace>.lineitem_s0}, lineitem.tbl as plain appended target-size data
 *       files, no deletes; every arm's table is registered from it;
 *   <li>{@code <input.location>rf1/lineitem.tbl.u<k>}: set k's RF1 inserts, the first {@code
 *       cdc.share} of the orders in dbgen's file (all of them at 1);
 *   <li>{@code <input.location>rf3/update.<k>}: the rows of set k's RF3 orders as dbgen wrote them
 *       (lineitem.tbl or set k-1's RF1 file), one line each; ingestion applies {@link
 *       Lineitem#rf3Update} to them.
 * </ul>
 *
 * <p>RF3 keys: SF x 2,250 x {@code cdc.share} orders per set, as RF1 has SF x 1,500 x {@code
 * cdc.share}, so a set updates about 1.5 times the rows it inserts (40 % inserts, 60 % updates). 80
 * % of them are S0 orders, evenly strided from an offset of {@code k * 7919}; 20 % are orders RF1
 * inserted in set k-1, taken with a fixed step (100 % S0 orders for k = 1). Deterministic: both
 * arms and every rerun apply the same sets.
 *
 * <p>RF3 changes only columns it computes from the row's keys and part (see {@link
 * Lineitem#rf3Update}), so an order's dbgen rows give its update in every set, including an order
 * updated before. Ingestion then needs no read of the table, as a CDC writer that upserts.
 */
final class Prepare {
  private static final Logger LOG = LoggerFactory.getLogger(Prepare.class);

  /** Snapshot summary key of the last CDC set applied (D-3); S0 is set 0. */
  static final String SET_KEY = "pf-bm.set";

  private static final int RF3_ORDERS_PER_SF = 2250;
  private static final double RF3_FROM_S0 = 0.8;
  private static final int OFFSET_STEP = 7919;

  private Prepare() {}

  static void run(BenchmarkEnv env, Path dbgenDir, double sf, int sets) {
    BenchmarkSettings settings = env.settings();
    Table s0 = createS0Table(env.catalog(), settings.s0Table());
    Path lineitem = dbgenDir.resolve("lineitem.tbl");
    long[] s0Orders = writeS0(s0, lineitem, settings.targetSizeBytes());

    double share = settings.cdcShare();
    int rf3Orders = (int) Math.max(1, Math.round(sf * RF3_ORDERS_PER_SF * share));
    // set k's RF3 rows, written locally: those of set k-1's RF1 orders now, those of S0's orders in
    // one pass over lineitem.tbl after the loop
    List<Path> rf3Rows = new ArrayList<>();
    List<BufferedWriter> writers = new ArrayList<>();
    Map<Long, List<Integer>> s0Picks = new HashMap<>();
    Path previousRf1 = null;
    try {
      for (int k = 1; k <= sets; k++) {
        Path rf1 = dbgenDir.resolve("lineitem.tbl.u" + k);
        if (!Files.exists(rf1)) {
          throw new PerfException("dbgen made no " + rf1 + "; run dbgen -U with at least " + sets);
        }
        if (share < 1) {
          rf1 = firstOrders(rf1, dbgenDir.resolve("rf1.insert." + k), share);
        }
        upload(env.io(), rf1, rf1Location(settings, k));
        List<Long> rf1Orders = previousRf1 == null ? List.of() : orderKeys(previousRf1);
        Set<Long> keys = new LinkedHashSet<>(rf3Keys(k, rf3Orders, s0Orders, rf1Orders));
        Path rows = dbgenDir.resolve("rf3.update." + k);
        BufferedWriter writer = Files.newBufferedWriter(rows, StandardCharsets.UTF_8);
        rf3Rows.add(rows);
        writers.add(writer);
        if (previousRf1 != null) {
          Set<Long> fromRf1 = new LinkedHashSet<>(rf1Orders);
          fromRf1.retainAll(keys);
          copyRows(previousRf1, fromRf1, writer);
          keys.removeAll(fromRf1);
        }
        for (long key : keys) {
          s0Picks.computeIfAbsent(key, any -> new ArrayList<>()).add(k - 1);
        }
        previousRf1 = rf1;
      }
      copyS0Rows(lineitem, s0Picks, writers);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write the RF3 rows under " + dbgenDir, e);
    } finally {
      for (BufferedWriter writer : writers) {
        try {
          writer.close();
        } catch (IOException e) {
          LOG.warn("closing an RF3 rows file failed: {}", e.getMessage());
        }
      }
    }
    for (int k = 1; k <= sets; k++) {
      upload(env.io(), rf3Rows.get(k - 1), rf3Location(settings, k));
    }
    LOG.info(
        "prepared S0 ({} orders) and {} sets of RF1 inserts and {} RF3 orders under {}",
        s0Orders.length,
        sets,
        rf3Orders,
        settings.inputLocation());
  }

  static String rf1Location(BenchmarkSettings settings, int k) {
    return settings.inputLocation() + "rf1/lineitem.tbl.u" + k;
  }

  static String rf3Location(BenchmarkSettings settings, int k) {
    return settings.inputLocation() + "rf3/update." + k;
  }

  /** The RF3 order keys of set {@code k}; see the class comment. */
  static List<Long> rf3Keys(int k, int count, long[] s0Orders, List<Long> previousRf1) {
    int fromRf1 =
        k == 1 ? 0 : Math.min(previousRf1.size(), count - (int) Math.round(count * RF3_FROM_S0));
    int fromS0 = count - fromRf1;
    int stride = Math.max(1, s0Orders.length / fromS0);
    int offset = (int) (((long) k * OFFSET_STEP) % s0Orders.length);
    Set<Long> keys = new LinkedHashSet<>();
    for (int j = 0; j < fromS0; j++) {
      keys.add(s0Orders[(int) ((offset + (long) j * stride) % s0Orders.length)]);
    }
    if (fromRf1 > 0) {
      int step = Math.max(1, previousRf1.size() / fromRf1);
      for (int j = 0; j < fromRf1; j++) {
        keys.add(previousRf1.get(j * step));
      }
    }
    return new ArrayList<>(keys);
  }

  private static Table createS0Table(Catalog catalog, TableIdentifier id) {
    if (catalog instanceof SupportsNamespaces
        && !((SupportsNamespaces) catalog).namespaceExists(id.namespace())) {
      ((SupportsNamespaces) catalog).createNamespace(id.namespace());
    }
    if (catalog.tableExists(id)) {
      throw new PerfException(id + " exists already: prepare writes S0 once");
    }
    return catalog.createTable(
        id,
        Lineitem.SCHEMA,
        PartitionSpec.unpartitioned(),
        Map.of(TableProperties.FORMAT_VERSION, "2"));
  }

  /** Appends lineitem.tbl as S0 and returns S0's order keys, in file order. */
  private static long[] writeS0(Table table, Path lineitem, long targetSize) {
    Set<Long> orders = new LinkedHashSet<>();
    TaskWriter<Record> writer = Lineitem.dataWriter(table, targetSize);
    DataFile[] files;
    try (BufferedReader reader = Files.newBufferedReader(lineitem, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          Record row = Lineitem.parse(line);
          orders.add((Long) row.getField(Lineitem.ORDER_KEY));
          writer.write(row);
        }
      }
      files = writer.dataFiles();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write S0 from " + lineitem, e);
    }
    AppendFiles append = table.newAppend();
    for (DataFile file : files) {
      append.appendFile(file);
    }
    append.set(SET_KEY, "0").commit();
    LOG.info("{}: S0 committed, {} data files", table.name(), files.length);
    return orders.stream().mapToLong(Long::longValue).toArray();
  }

  /** Copies the lines of {@code orders} in {@code tbl} to {@code writer}. */
  private static void copyRows(Path tbl, Set<Long> orders, BufferedWriter writer)
      throws IOException {
    try (BufferedReader reader = Files.newBufferedReader(tbl, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty() && orders.contains(orderKey(line))) {
          writer.write(line);
          writer.newLine();
        }
      }
    }
  }

  /** Copies each line of lineitem.tbl whose order is picked to the writers of its sets. */
  private static void copyS0Rows(
      Path lineitem, Map<Long, List<Integer>> picks, List<BufferedWriter> writers)
      throws IOException {
    try (BufferedReader reader = Files.newBufferedReader(lineitem, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null) {
        List<Integer> sets = line.isEmpty() ? null : picks.get(orderKey(line));
        if (sets != null) {
          for (int set : sets) {
            writers.get(set).write(line);
            writers.get(set).newLine();
          }
        }
      }
    }
  }

  /** Writes the lines of the first {@code share} of the orders in {@code rf1} to {@code out}. */
  private static Path firstOrders(Path rf1, Path out, double share) throws IOException {
    List<Long> orders = orderKeys(rf1);
    Set<Long> kept =
        new HashSet<>(orders.subList(0, (int) Math.max(1, Math.round(orders.size() * share))));
    try (BufferedWriter writer = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
      copyRows(rf1, kept, writer);
    }
    return out;
  }

  private static long orderKey(String line) {
    return Long.parseLong(line.substring(0, line.indexOf('|')));
  }

  private static List<Long> orderKeys(Path rf1) {
    Set<Long> keys = new LinkedHashSet<>();
    try (BufferedReader reader = Files.newBufferedReader(rf1, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (!line.isEmpty()) {
          keys.add(orderKey(line));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + rf1, e);
    }
    return new ArrayList<>(keys);
  }

  private static void upload(FileIO io, Path file, String location) {
    try (OutputStream out = io.newOutputFile(location).createOrOverwrite()) {
      Files.copy(file, out);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to upload " + file + " to " + location, e);
    }
  }
}

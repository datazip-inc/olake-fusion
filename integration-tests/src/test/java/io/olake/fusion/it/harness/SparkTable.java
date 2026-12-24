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

package io.olake.fusion.it.harness;

import io.olake.fusion.it.Contract.Names;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * One table, read through the user's query engine (Spark SQL over Spark Connect). Tables and
 * namespaces are created and written by OLake. Spark reads rows and the engine's own metadata
 * tables; its only writes are a rollback and global equality deletes, which OLake never writes.
 */
public final class SparkTable {
  /** Iceberg's {@code content} values in the {@code files} metadata table. */
  public static final int DATA = 0;

  public static final int POSITION_DELETES = 1;
  public static final int EQUALITY_DELETES = 2;

  /**
   * OLake keeps a row deleted in the source as a tombstone with {@code _op_type = 'd'}; a user's
   * "current data" query leaves those out, and so does {@link #rows}.
   */
  private static final String LIVE = " WHERE _op_type IS DISTINCT FROM 'd'";

  /** One live file from the engine's {@code files} metadata table. */
  public static final class FileInfo {
    private final String path;
    private final int content;
    private final long size;
    private final long records;
    private final String partition;

    FileInfo(String path, int content, long size, long records, String partition) {
      this.path = path;
      this.content = content;
      this.size = size;
      this.records = records;
      this.partition = partition;
    }

    public String path() {
      return path;
    }

    public int content() {
      return content;
    }

    public long size() {
      return size;
    }

    /** Rows in the file: data rows, or deleted rows for a delete file. */
    public long records() {
      return records;
    }

    /**
     * The file's partition as JSON, null fields left out: {@code {}} for a file of no partition (a
     * global delete), null when the table is not partitioned.
     */
    public String partition() {
      return partition;
    }

    @Override
    public String toString() {
      return "FileInfo[path="
          + path
          + ", content="
          + content
          + ", size="
          + size
          + ", records="
          + records
          + ", partition="
          + partition
          + "]";
    }
  }

  /** Script in the Spark Connect image that commits a global equality delete. */
  private static final String GLOBAL_EQ_DELETES_SCRIPT =
      "/opt/spark/scripts/global-eq-deletes.scala";

  private static final Duration SCRIPT_TIMEOUT = Duration.ofMinutes(3);

  private static SparkSession session;

  private final String catalog;
  private final String namespace;
  private final String name;
  /**
   * Whether the table is partitioned, so its {@code files} metadata table has a partition column.
   */
  private final boolean partitioned;

  /** A table of {@link Names#CATALOG}. */
  public SparkTable(String namespace, String name) {
    this(Names.CATALOG, namespace, name);
  }

  public SparkTable(String catalog, String namespace, String name) {
    this(catalog, namespace, name, false);
  }

  public SparkTable(String catalog, String namespace, String name, boolean partitioned) {
    this.catalog = catalog;
    this.namespace = namespace;
    this.name = name;
    this.partitioned = partitioned;
  }

  public String namespace() {
    return namespace;
  }

  public String name() {
    return name;
  }

  public String ident() {
    return catalog + ".`" + namespace + "`.`" + name + "`";
  }

  // Session

  public static synchronized SparkSession session() {
    if (session == null) {
      session = SparkSession.builder().remote(Env.SPARK_CONNECT_URL).getOrCreate();
    }
    return session;
  }

  public static List<Row> sql(String sql) {
    return session().sql(sql).collectAsList();
  }

  // Reads

  /** Live rows (tombstones excluded) as sorted {@code id|region|payload} strings. */
  public List<String> rows() {
    List<String> rows = new ArrayList<>();
    for (Row row : sql("SELECT CAST(id AS STRING), region, payload FROM " + ident() + LIVE)) {
      rows.add(row.getString(0) + "|" + row.getString(1) + "|" + row.getString(2));
    }
    Collections.sort(rows);
    return rows;
  }

  /** Live data and delete files of the current snapshot. */
  public List<FileInfo> files() {
    List<FileInfo> files = new ArrayList<>();
    String partition = partitioned ? "to_json(partition)" : "CAST(NULL AS STRING)";
    for (Row row :
        sql(
            "SELECT file_path, content, file_size_in_bytes, record_count, "
                + partition
                + " FROM "
                + ident()
                + ".files")) {
      files.add(
          new FileInfo(
              row.getString(0), row.getInt(1), row.getLong(2), row.getLong(3), row.getString(4)));
    }
    return files;
  }

  /**
   * Rows deleted by the live position deletes of the current snapshot, by the path of the data file
   * they delete from.
   */
  public Map<String, Long> positionDeletedRows() {
    Map<String, Long> deleted = new TreeMap<>();
    for (Row row :
        sql(
            "SELECT file_path, COUNT(*) FROM "
                + ident()
                + ".position_deletes GROUP BY file_path")) {
      deleted.put(row.getString(0), row.getLong(1));
    }
    return deleted;
  }

  /**
   * Id of the snapshot the table points at, or null when it has none. Read from the table's refs,
   * not from the newest row of {@code .snapshots}: after a rollback the newest snapshot is still
   * listed but is no longer the current one.
   */
  public String currentSnapshotId() {
    List<Row> rows =
        sql("SELECT CAST(snapshot_id AS STRING) FROM " + ident() + ".refs WHERE name = 'main'");
    return rows.isEmpty() ? null : rows.get(0).getString(0);
  }

  // Writes

  /**
   * Rolls the table back to {@code snapshotId}, the way a user time travels in their query engine.
   * Fusion then sees a table whose current snapshot changed and plans for it again.
   */
  public void rollbackTo(String snapshotId) {
    sql(
        "CALL "
            + catalog
            + ".system.rollback_to_snapshot(table => '"
            + namespace
            + "."
            + name
            + "', snapshot_id => "
            + snapshotId
            + ")");
  }

  /**
   * Deletes the rows of {@code ids} with one global equality delete: an equality delete on {@code
   * id} under an unpartitioned spec, which applies to every partition. Iceberg tables get these
   * after partition evolution; OLake never writes them. The table must be partitioned by {@code
   * identity(region)} alone, and keeps that partitioning afterwards.
   */
  public void addGlobalEqualityDeletes(Collection<Long> ids) {
    Docker.run(
        SCRIPT_TIMEOUT,
        "exec",
        Env.SPARK_CONNECT_CONTAINER,
        "/opt/spark/bin/spark-shell",
        "--master",
        "local[1]",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.it.table=" + catalog + "." + namespace + "." + name,
        "--conf",
        "spark.it.ids=" + ids.stream().map(String::valueOf).collect(Collectors.joining(",")),
        "-i",
        GLOBAL_EQ_DELETES_SCRIPT);
  }
}

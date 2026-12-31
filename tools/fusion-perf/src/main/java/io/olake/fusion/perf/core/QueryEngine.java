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

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;

import java.util.ArrayList;
import java.util.List;

/**
 * The user's query engine: Spark SQL over Spark Connect (the stack's spark-connect container, whose
 * spark-defaults.conf defines the catalog). Times TPC-H Q1 on a run's table.
 *
 * <p>The container's catalog reads the stack's MinIO. When the tool's settings have no {@code
 * s3.endpoint} (AWS S3, as in CI), this session points the catalog at AWS S3 instead, with the
 * tool's own credentials: settings on a Spark Connect session apply to that session only.
 */
public final class QueryEngine implements AutoCloseable {
  /**
   * TPC-H Q1 (pricing summary report) with the specification's validation delta of 90 days. The
   * columns are decimals, so its result is exact and does not depend on the order rows are read in:
   * a compaction must leave it unchanged.
   */
  static final String Q1 =
      "SELECT l_returnflag, l_linestatus, sum(l_quantity) AS sum_qty,"
          + " sum(l_extendedprice) AS sum_base_price,"
          + " sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,"
          + " sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,"
          + " avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price,"
          + " avg(l_discount) AS avg_disc, count(*) AS count_order"
          + " FROM %s"
          + " WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY"
          + " GROUP BY l_returnflag, l_linestatus"
          + " ORDER BY l_returnflag, l_linestatus";

  /** One timed query: its rows, as text, and how long it took. */
  public static final class Result {
    private final List<String> rows;
    private final long millis;

    Result(List<String> rows, long millis) {
      this.rows = List.copyOf(rows);
      this.millis = millis;
    }

    public List<String> rows() {
      return rows;
    }

    public long millis() {
      return millis;
    }
  }

  private final SparkSession session;

  /**
   * Connects to Spark Connect at {@code url}.
   *
   * @param catalog the catalog name in the engine; the same as in Fusion
   */
  public QueryEngine(String url, PerfConfig config, String catalog) {
    this.session = SparkSession.builder().remote(url).getOrCreate();
    if (config.get("s3.endpoint", null) == null) {
      useAwsS3(config, "spark.sql.catalog." + catalog + ".");
    }
  }

  /** Runs TPC-H Q1 on the table and times it, collecting every row. */
  public Result tpchQ1(String tableName) {
    long started = System.nanoTime();
    List<Row> rows;
    try {
      rows = session.sql(String.format(Q1, quote(tableName))).collectAsList();
    } catch (Exception e) {
      // SparkException (a checked exception Scala does not declare) when the engine fails
      throw new PerfException("Q1 on " + tableName + " failed: " + e.getMessage(), e);
    }
    long millis = (System.nanoTime() - started) / 1_000_000;
    List<String> text = new ArrayList<>();
    rows.forEach(row -> text.add(row.mkString("|")));
    return new Result(text, millis);
  }

  /** {@code catalog.namespace.table} with each part quoted. */
  static String quote(String tableName) {
    StringBuilder quoted = new StringBuilder();
    for (String part : tableName.split("\\.")) {
      quoted.append(quoted.length() == 0 ? "" : ".").append('`').append(part).append('`');
    }
    return quoted.toString();
  }

  private void useAwsS3(PerfConfig config, String prefix) {
    String accessKey = config.get("s3.access-key-id", null);
    String secretKey;
    String sessionToken = null;
    if (accessKey != null) {
      secretKey = config.require("s3.secret-access-key");
    } else {
      AwsCredentials credentials = DefaultCredentialsProvider.create().resolveCredentials();
      accessKey = credentials.accessKeyId();
      secretKey = credentials.secretAccessKey();
      if (credentials instanceof AwsSessionCredentials) {
        sessionToken = ((AwsSessionCredentials) credentials).sessionToken();
      }
    }
    session.conf().unset(prefix + "s3.endpoint");
    session.conf().set(prefix + "s3.path-style-access", "false");
    session.conf().set(prefix + "client.region", config.require("s3.region"));
    session.conf().set(prefix + "s3.access-key-id", accessKey);
    session.conf().set(prefix + "s3.secret-access-key", secretKey);
    if (sessionToken != null) {
      session.conf().set(prefix + "s3.session-token", sessionToken);
    } else {
      session.conf().unset(prefix + "s3.session-token");
    }
  }

  @Override
  public void close() {
    session.close();
  }
}

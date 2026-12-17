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

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.stream.Collectors;

/**
 * The Spark arm's compaction: {@code rewrite_data_files} on the arm's long-lived Spark driver (a
 * Spark Connect server in Kind, {@code benchmark/spark-arm.yaml}), whose executors are Kubernetes
 * pods with the same settings as Fusion's optimizer.
 */
final class SparkArm implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(SparkArm.class);

  private final BenchmarkSettings settings;
  private final SparkSession session;

  SparkArm(BenchmarkSettings settings) {
    this.settings = settings;
    this.session = SparkSession.builder().remote(settings.sparkArmUrl()).create();
  }

  static final String TYPE = "rewrite_data_files";

  /** --compaction: one rewrite_data_files call; returns its row, failed calls too. */
  CommitRow compact(TableIdentifier table, ArmResources resources) {
    String options =
        settings.sparkRewriteOptions().entrySet().stream()
            .map(e -> "'" + e.getKey() + "', '" + e.getValue() + "'")
            .collect(Collectors.joining(", "));
    String sql =
        "CALL "
            + settings.catalogName()
            + ".system.rewrite_data_files(table => '"
            + table
            + "'"
            + (options.isEmpty() ? "" : ", options => map(" + options + ")")
            + ")";
    Instant start = Instant.now();
    String status = "SUCCESS";
    try {
      session.sql(sql).collectAsList();
      LOG.info("{}: {} done", table, sql);
    } catch (Exception e) {
      // SparkException (checked in Scala, not declared) when the procedure fails
      LOG.error("{}: {} failed: {}", table, sql, e.getMessage());
      status = "FAILED";
    }
    return resources.row(TYPE, status, start, Instant.now());
  }

  @Override
  public void close() {
    session.close();
  }
}

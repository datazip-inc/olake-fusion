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

import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * --compaction on the Spark arm: rewrite_data_files with Iceberg defaults (R7), recorded with the
 * resources it used (R12).
 */
final class SparkCompaction {
  private static final Logger LOG = LoggerFactory.getLogger(SparkCompaction.class);

  private SparkCompaction() {}

  /** @return true when the rewrite succeeded */
  static boolean run(BenchmarkEnv env) {
    ModeGuard.requireS0(
        env.table(Arm.SPARK)
            .orElseThrow(() -> new BenchmarkException(env.tableId() + ": S0 missing")));
    // R14: no compaction and no row unless both arms have the same resources
    ResourceCheckMode.require(
        env.config(), new Kubectl(ResourceCheckMode.benchmarkNamespace(env.config())));
    ResourceCheckMode.requireDriverHeap(env.config());
    SparkSession spark =
        SparkSessions.create(
            env, Arm.SPARK, "pf-benchmark-compaction", SparkSessions.COMPACTION_PREFIX);
    Instant start = Instant.now();
    String status = "SUCCESS";
    try {
      Table table = Spark3Util.loadIcebergTable(spark, SparkSessions.tableName(env));
      // the same action CALL system.rewrite_data_files runs, without the SQL extensions
      RewriteDataFiles.Result result = SparkActions.get(spark).rewriteDataFiles(table).execute();
      LOG.info(
          "{}: rewrite_data_files rewrote {} files into {}, {} bytes",
          env.tableId(),
          result.rewrittenDataFilesCount(),
          result.addedDataFilesCount(),
          result.rewrittenBytesCount());
    } catch (Exception e) {
      status = "FAILED";
      LOG.error("{}: rewrite_data_files failed", env.tableId(), e);
    }
    Instant end = Instant.now();
    Usage usage = ownUsage(spark);
    env.compactions(Arm.SPARK)
        .append(
            CsvRows.compaction(
                new CompactionRow(
                    Arm.SPARK.id(),
                    start,
                    end,
                    status,
                    usage == null ? null : usage.executorsUsed(),
                    usage == null ? null : usage.memoryUsed(),
                    usage == null ? null : usage.coresUsed())));
    spark.stop();
    return "SUCCESS".equals(status);
  }

  /** This application ran only the rewrite, so all its stages count; null when unavailable. */
  private static Usage ownUsage(SparkSession spark) {
    try {
      String ui = spark.sparkContext().uiWebUrl().get();
      String stages = SparkRest.stages(ui, spark.sparkContext().applicationId());
      return SparkUsage.fromStages(stages, description -> true);
    } catch (RuntimeException e) {
      LOG.warn("Spark arm usage metrics unavailable: {}", e.getMessage());
      return null;
    }
  }
}

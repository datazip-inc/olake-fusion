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

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

/**
 * --query: the long-lived query pod of one arm (D-13). Runs TPC-H Q1 at each query cron firing and
 * appends its row; the Fusion-arm pod also records Fusion's Runs (R12). A firing is skipped while
 * the previous query still runs, since the next firing is computed after it ends.
 */
final class QueryRunner {
  private static final Logger LOG = LoggerFactory.getLogger(QueryRunner.class);

  /** TPC-H Q1 with DELTA = 90. */
  static final String Q1 =
      "SELECT l_returnflag, l_linestatus, sum(l_quantity) AS sum_qty,"
          + " sum(l_extendedprice) AS sum_base_price,"
          + " sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,"
          + " sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,"
          + " avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price,"
          + " avg(l_discount) AS avg_disc, count(*) AS count_order"
          + " FROM %s"
          + " WHERE l_shipdate <= date '1998-12-01' - interval '90' day"
          + " GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus";

  private QueryRunner() {}

  static void run(BenchmarkEnv env, Arm arm) throws InterruptedException {
    ModeGuard.requireS0(
        env.table(arm).orElseThrow(() -> new BenchmarkException(env.tableId() + ": S0 missing")));
    ExecutionTime cron =
        ExecutionTime.forCron(
            new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX))
                .parse(env.config().get("query.cron")));
    SparkSession spark =
        SparkSessions.create(env, arm, "pf-benchmark-query-" + arm.id(), "query.spark.");
    String sql = String.format(Q1, SparkSessions.tableName(env));
    QueryRecorder recorder = new QueryRecorder(arm.id());
    FusionPoller poller = arm == Arm.FUSION ? new FusionPoller(env) : null;
    LOG.info("{}: query pod started for the {} arm", env.tableId(), arm.id());

    while (!Thread.currentThread().isInterrupted()) {
      ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);
      ZonedDateTime next =
          cron.nextExecution(now)
              .orElseThrow(() -> new BenchmarkException("query.cron never fires"));
      Thread.sleep(Duration.between(now, next).toMillis());
      fire(env, arm, spark, sql, recorder, poller);
    }
  }

  private static void fire(
      BenchmarkEnv env,
      Arm arm,
      SparkSession spark,
      String sql,
      QueryRecorder recorder,
      FusionPoller poller) {
    if (poller != null) {
      try {
        poller.poll();
      } catch (BenchmarkException e) {
        // the next firing retries; the query still runs
        LOG.warn("{}: polling Fusion failed: {}", env.tableId(), e.getMessage());
      }
    }
    Instant time = Instant.now();
    Duration compactionTime =
        CompactionTime.sumBefore(CsvRows.compactions(env.compactions(arm).lines()), time);
    QueryRow row = recorder.record(time, compactionTime, () -> spark.sql(sql).collectAsList());
    env.queries(arm).append(CsvRows.query(row));
    LOG.info(
        "{}: {} arm Q1 at {}: runtime {} ms, error {}",
        env.tableId(),
        arm.id(),
        time,
        row.runtimeMs(),
        row.error());
  }
}

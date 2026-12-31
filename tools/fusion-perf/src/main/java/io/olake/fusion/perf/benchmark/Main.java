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

import io.olake.fusion.perf.core.QueryEngine;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Entry point of the query runtime benchmark, Fusion against Spark; {@code scripts/benchmark.sh}
 * runs it and its README tells how.
 *
 * <pre>
 *   Main --config FILE [key=value ...] prepare --dbgen-dir DIR --sf N --sets N
 *   Main --config FILE [key=value ...] run --run-dir DIR [--arms FUSION,SPARK]
 *   Main --config FILE [key=value ...] --arm FUSION|SPARK --ingestion|--compaction|--query
 *       --run-dir DIR
 * </pre>
 *
 * <p>{@code run} registers each arm's table from S0 and fires, in this process, {@code
 * ingestion.cron} (the next set on every arm), {@code query.cron} (Q1 on every arm) and, on the
 * Spark arm, {@code compaction.spark.cron}; on the Fusion arm {@code --compaction} runs once and
 * Fusion's own crons compact. It stops when no set is left. The other commands run one step once.
 */
public final class Main {
  private static final Logger LOG = LoggerFactory.getLogger(Main.class);
  private static final long FUSION_POLL_SECONDS = 30;
  /** How long the end of a run waits for Fusion runs still going, as CronJob.close does. */
  private static final Duration LAST_RUN_TIMEOUT = Duration.ofHours(1);

  private Main() {}

  public static void main(String[] args) throws Exception {
    System.exit(run(args));
  }

  static int run(String[] args) throws Exception {
    Path config = Paths.get("tools/fusion-perf/config/benchmark.properties");
    Map<String, String> overrides = new LinkedHashMap<>();
    Map<String, String> options = new LinkedHashMap<>();
    String command = null;
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (arg.equals("--config")) {
        config = Paths.get(args[++i]);
      } else if (arg.equals("prepare") || arg.equals("run")) {
        command = arg;
      } else if (arg.equals("--ingestion") || arg.equals("--compaction") || arg.equals("--query")) {
        command = arg.substring(2);
      } else if (arg.startsWith("--")) {
        options.put(arg.substring(2), args[++i]);
      } else if (arg.contains("=")) {
        overrides.put(arg.substring(0, arg.indexOf('=')), arg.substring(arg.indexOf('=') + 1));
      } else {
        System.err.println("unknown argument " + arg + "; see " + Main.class.getName());
        return 2;
      }
    }
    if (command == null) {
      System.err.println("no command; see " + Main.class.getName());
      return 2;
    }
    BenchmarkSettings settings = BenchmarkSettings.load(config, overrides);
    try (BenchmarkEnv env = new BenchmarkEnv(settings)) {
      switch (command) {
        case "prepare":
          Prepare.run(
              env,
              Paths.get(options.get("dbgen-dir")),
              Double.parseDouble(options.get("sf")),
              Integer.parseInt(options.get("sets")));
          return 0;
        case "run":
          return runBenchmark(env, options);
        default:
          return step(env, command, options);
      }
    }
  }

  private static int runBenchmark(BenchmarkEnv env, Map<String, String> options)
      throws InterruptedException {
    BenchmarkSettings settings = env.settings();
    Results results = new Results(Paths.get(options.get("run-dir")));
    List<Arm> arms = new ArrayList<>();
    for (String arm : options.getOrDefault("arms", "FUSION,SPARK").split(",")) {
      arms.add(Arm.parse(arm));
    }
    Map<String, Object> result = new LinkedHashMap<>();
    Instant started = Instant.now();
    result.put("arms", arms);
    result.put("started", started.toString());
    result.put("settings", settings.all());
    results.result(result);

    FusionArm fusionArm = new FusionArm(env, started);
    if (arms.contains(Arm.FUSION)) {
      fusionArm.setup();
    }
    Map<Arm, Table> tables = new EnumMap<>(Arm.class);
    Map<Arm, ArmResources> resources = new EnumMap<>(Arm.class);
    Map<Arm, QueryEngine> engines = new EnumMap<>(Arm.class);
    for (Arm arm : arms) {
      tables.put(arm, registerFromS0(env.catalog(), settings.s0Table(), settings.table(arm)));
      resources.put(arm, new ArmResources(settings.kubectl(arm)));
      engines.put(
          arm, new QueryEngine(settings.queryUrl(arm), settings.config(), settings.catalogName()));
    }
    if (arms.contains(Arm.FUSION)) {
      fusionArm.configure(tables.get(Arm.FUSION));
    }
    SparkArm sparkArm = arms.contains(Arm.SPARK) ? new SparkArm(settings) : null;

    CountDownLatch noSetsLeft = new CountDownLatch(1);
    List<CronJob> jobs = new ArrayList<>();
    ScheduledExecutorService fusionPoll = Executors.newSingleThreadScheduledExecutor();
    try {
      jobs.add(
          new CronJob(
              "ingestion",
              settings.ingestionCron(),
              () -> {
                List<Integer> applied =
                    forEachArm(
                        arms,
                        arm -> {
                          CommitRow row = Ingestion.applyNext(env, tables.get(arm));
                          if (row == null) {
                            return -1;
                          }
                          results.commit(arm, row);
                          return 1;
                        });
                if (applied.stream().allMatch(set -> set == -1)) {
                  noSetsLeft.countDown();
                }
              }));
      jobs.add(
          new CronJob(
              "query",
              settings.queryCron(),
              () ->
                  forEachArm(
                      arms,
                      arm -> {
                        query(settings, engines.get(arm), arm, results);
                        return 0;
                      })));
      if (sparkArm != null && !settings.sparkCompactionCron().isEmpty()) {
        jobs.add(
            new CronJob(
                "spark-compaction",
                settings.sparkCompactionCron(),
                () ->
                    results.commit(
                        Arm.SPARK,
                        sparkArm.compact(settings.table(Arm.SPARK), resources.get(Arm.SPARK)))));
      }
      if (arms.contains(Arm.FUSION)) {
        fusionPoll.scheduleWithFixedDelay(
            () -> recordFusion(fusionArm, settings, resources, results),
            FUSION_POLL_SECONDS,
            FUSION_POLL_SECONDS,
            TimeUnit.SECONDS);
      }
      noSetsLeft.await();
      LOG.info("no CDC set left: stopping");
    } finally {
      jobs.forEach(CronJob::close);
      fusionPoll.shutdownNow();
      fusionPoll.awaitTermination(1, TimeUnit.MINUTES);
      if (arms.contains(Arm.FUSION)) {
        try {
          // as the jobs' close waits for a running Spark compaction
          fusionArm.awaitRunning(settings.table(Arm.FUSION), LAST_RUN_TIMEOUT);
        } catch (RuntimeException e) {
          LOG.warn("Fusion runs not awaited: {}", e.getMessage());
        }
        recordFusion(fusionArm, settings, resources, results);
      }
      saveTableState(env, tables, results);
      if (sparkArm != null) {
        sparkArm.close();
      }
      engines.values().forEach(QueryEngine::close);
      resources.values().forEach(ArmResources::close);
      result.put("finished", Instant.now().toString());
      results.result(result);
    }
    return failedQueries(results);
  }

  /** 1 when a query failed, so a run with gaps in its latencies does not pass for a clean one. */
  private static int failedQueries(Results results) {
    if (results.failedQueries() > 0) {
      LOG.error("{} queries failed", results.failedQueries());
      return 1;
    }
    return 0;
  }

  /**
   * Each arm's snapshots (time, operation, summary) and Fusion's Runs with their summaries, for
   * plot.py's table of what each compaction did, and each arm's health history as Fusion checked
   * it, for plot.py's health chart.
   */
  private static void saveTableState(BenchmarkEnv env, Map<Arm, Table> tables, Results results) {
    for (Map.Entry<Arm, Table> entry : tables.entrySet()) {
      try {
        Table table = entry.getValue();
        table.refresh();
        List<Map<String, Object>> snapshots = new ArrayList<>();
        for (Snapshot snapshot : table.snapshots()) {
          Map<String, Object> row = new LinkedHashMap<>();
          row.put("timestamp-ms", snapshot.timestampMillis());
          row.put("operation", snapshot.operation());
          row.put("summary", snapshot.summary());
          snapshots.add(row);
        }
        results.json("snapshots-" + entry.getKey().name() + ".json", snapshots);
        if (entry.getKey() == Arm.FUSION) {
          results.json(
              "processes-FUSION.json",
              env.fusion()
                  .optimizingProcessesJson(
                      env.settings().catalogName(), env.settings().table(Arm.FUSION)));
        }
      } catch (RuntimeException e) {
        LOG.warn("{}: table state not saved: {}", entry.getKey(), e.getMessage());
      }
      try {
        // Fusion checks every table of its catalogs, the Spark arm's too
        results.json(
            "health-" + entry.getKey().name() + ".json",
            env.fusion()
                .healthHistory(env.settings().catalogName(), env.settings().table(entry.getKey())));
      } catch (RuntimeException e) {
        LOG.warn("{}: health history not saved: {}", entry.getKey(), e.getMessage());
      }
    }
  }

  /** --ingestion, --compaction or --query, once, on {@code --arm}. */
  private static int step(BenchmarkEnv env, String command, Map<String, String> options) {
    BenchmarkSettings settings = env.settings();
    Arm arm = Arm.parse(options.get("arm"));
    TableIdentifier id = settings.table(arm);
    Results results = new Results(Paths.get(options.get("run-dir")));
    switch (command) {
      case "ingestion":
        CommitRow row = Ingestion.applyNext(env, env.catalog().loadTable(id));
        if (row == null) {
          System.out.println("no set prepared after the last applied one");
        } else {
          results.commit(arm, row);
          System.out.println(row.detail);
        }
        return 0;
      case "compaction":
        if (arm == Arm.FUSION) {
          new FusionArm(env).configure(env.catalog().loadTable(id));
        } else {
          try (ArmResources resources = new ArmResources(settings.kubectl(arm));
              SparkArm spark = new SparkArm(settings)) {
            results.commit(arm, spark.compact(id, resources));
          }
        }
        return 0;
      default:
        try (QueryEngine engine =
            new QueryEngine(settings.queryUrl(arm), settings.config(), settings.catalogName())) {
          query(settings, engine, arm, results);
        }
        return failedQueries(results);
    }
  }

  private static void query(
      BenchmarkSettings settings, QueryEngine engine, Arm arm, Results results) {
    Instant start = Instant.now();
    long millis;
    try {
      millis = engine.tpchQ1(settings.catalogName() + "." + settings.table(arm)).millis();
    } catch (RuntimeException e) {
      results.queryFailed(arm, start);
      throw e;
    }
    results.query(arm, start, millis);
    LOG.info("{}: Q1 {} ms", arm, millis);
  }

  private static void recordFusion(
      FusionArm fusionArm,
      BenchmarkSettings settings,
      Map<Arm, ArmResources> resources,
      Results results) {
    try {
      fusionArm.record(settings.table(Arm.FUSION), resources.get(Arm.FUSION), results);
    } catch (RuntimeException e) {
      LOG.warn("Fusion runs not read: {}", e.getMessage());
    }
  }

  /** Registers {@code id} at S0's current metadata, replacing an earlier run's table. */
  private static Table registerFromS0(Catalog catalog, TableIdentifier s0Id, TableIdentifier id) {
    Table s0 = catalog.loadTable(s0Id);
    String metadata = ((HasTableOperations) s0).operations().current().metadataFileLocation();
    if (catalog.tableExists(id)) {
      // the files stay: they live under S0's location, which every arm's table shares
      catalog.dropTable(id, false);
    }
    Table table = catalog.registerTable(id, metadata);
    LOG.info("{}: registered from {}", id, metadata);
    return table;
  }

  /** Runs {@code step} on every arm at once; an arm that fails is logged and gives -1. */
  private static List<Integer> forEachArm(List<Arm> arms, ArmStep step) {
    List<CompletableFuture<Integer>> running = new ArrayList<>();
    for (Arm arm : arms) {
      running.add(
          CompletableFuture.supplyAsync(
              () -> {
                try {
                  return step.run(arm);
                } catch (RuntimeException e) {
                  LOG.error("{}: {}", arm, e.getMessage(), e);
                  return 0;
                }
              }));
    }
    List<Integer> values = new ArrayList<>();
    running.forEach(future -> values.add(future.join()));
    return values;
  }

  @FunctionalInterface
  private interface ArmStep {
    int run(Arm arm);
  }
}

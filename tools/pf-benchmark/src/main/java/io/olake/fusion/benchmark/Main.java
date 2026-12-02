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
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.InputFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Entry point. One invocation does one unit of work and exits (D-1), except --query (D-13).
 *
 * <pre>
 * --load --arm spark|fusion          S0 (R1)
 * --ingestion --arm spark|fusion     the next CDC set (R3, R13)
 * --compaction --arm spark           rewrite_data_files (R7)
 * --compaction --arm fusion          Fusion optimizing properties, once (R8)
 * --query --arm spark|fusion         the long-lived query pod (R9)
 * --stop --out DIR                   end the run, download results (R10)
 * --rollback                         both arms back to S0 (R11)
 * --check                            compare compaction resources, then start the CronJobs (R14)
 * --run --out DIR                    --check, wait run.duration, then --stop --out DIR (R15)
 * --config FILE                      default: $PF_CONFIG or /etc/pf-benchmark/benchmark.properties
 * </pre>
 *
 * Exit code 0 on success (including "S0 exists already"), 1 on any failure.
 */
public final class Main {
  private static final Logger LOG = LoggerFactory.getLogger(Main.class);
  private static final String DEFAULT_CONFIG = "/etc/pf-benchmark/benchmark.properties";

  private Main() {}

  public static void main(String[] args) {
    int exitCode;
    try {
      exitCode = run(parseArgs(args)) ? 0 : 1;
    } catch (BenchmarkException e) {
      LOG.error(e.getMessage());
      exitCode = 1;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      exitCode = 1;
    } catch (RuntimeException e) {
      LOG.error("Benchmark mode failed", e);
      exitCode = 1;
    }
    System.exit(exitCode);
  }

  private static boolean run(Map<String, String> args) throws InterruptedException {
    String config =
        args.getOrDefault("config", System.getenv().getOrDefault("PF_CONFIG", DEFAULT_CONFIG));
    try (BenchmarkEnv env = new BenchmarkEnv(BenchmarkConfig.load(Path.of(config)))) {
      String mode = args.get("mode");
      if (mode == null) {
        throw new BenchmarkException(
            "Missing mode: --load, --ingestion, --compaction, --query, --stop, --rollback,"
                + " --check or --run");
      }
      switch (mode) {
        case "load":
          S0Loader.load(env.catalog(arm(args)), env.tableId(), s0Input(env));
          return true;
        case "ingestion":
          ingestion(env, arm(args));
          return true;
        case "compaction":
          return compaction(env, arm(args));
        case "query":
          QueryRunner.run(env, arm(args));
          return true;
        case "stop":
          if (!args.containsKey("out")) {
            throw new BenchmarkException("--stop needs --out DIR");
          }
          return StopMode.run(env, Path.of(args.get("out")));
        case "rollback":
          rollback(env);
          return true;
        case "check":
          ResourceCheckMode.checkAndStart(env.config());
          return true;
        case "run":
          if (!args.containsKey("out")) {
            throw new BenchmarkException("--run needs --out DIR");
          }
          return timedRun(env, Path.of(args.get("out")));
        default:
          throw new BenchmarkException("Unknown mode --" + mode);
      }
    }
  }

  /** R13: S0 is loaded only before the run has started; a missing table mid-run fails. */
  private static void ingestion(BenchmarkEnv env, Arm arm) {
    TableIdentifier id = env.tableId();
    boolean hasS0 = env.table(arm).map(t -> t.currentSnapshot() != null).orElse(false);
    if (IngestionGuard.decide(hasS0, env.resultsExist()) == IngestionGuard.Decision.LOAD_S0) {
      S0Loader.load(env.catalog(arm), id, s0Input(env));
    }
    Table table = env.catalog(arm).loadTable(id);
    int applied = Ingestion.runOnce(table, env.inputSets());
    LOG.info("{}: {} arm applied set {}", id, arm.id(), applied);
  }

  private static boolean compaction(BenchmarkEnv env, Arm arm) {
    if (arm == Arm.SPARK) {
      return SparkCompaction.run(env);
    }
    Table table =
        env.table(arm).orElseThrow(() -> new BenchmarkException(env.tableId() + ": S0 missing"));
    ModeGuard.requireS0(table);
    BenchmarkConfig config = env.config();
    FusionArmConfigurer.configure(
        table,
        new FusionArmSettings(
            emptyToNull(config.get("fusion.minor.cron")),
            emptyToNull(config.get("fusion.major.cron")),
            emptyToNull(config.get("fusion.full.cron")),
            Long.parseLong(config.get("fusion.target-size-bytes", "536870912"))));
    LOG.info("{}: Fusion arm optimizing properties set", env.tableId());
    return true;
  }

  /**
   * R15: starts the run like --check, waits run.duration, then stops it like --stop. The run keeps
   * going if this process dies before the deadline; --stop then ends it by hand.
   */
  private static boolean timedRun(BenchmarkEnv env, Path outDir) throws InterruptedException {
    Duration duration = RunDuration.parse(env.config().require("run.duration"));
    ResourceCheckMode.checkAndStart(env.config());
    Instant deadline = Instant.now().plus(duration);
    LOG.info("Run {} started; stops at {} ({})", env.config().get("run.id"), deadline, duration);
    while (Instant.now().isBefore(deadline)) {
      Duration left = Duration.between(Instant.now(), deadline);
      Thread.sleep(Math.min(left.toMillis(), Duration.ofMinutes(30).toMillis()));
      if (Instant.now().isBefore(deadline)) {
        LOG.info(
            "Run {}: {} left",
            env.config().get("run.id"),
            Duration.between(Instant.now(), deadline));
      }
    }
    return StopMode.run(env, outDir);
  }

  private static void rollback(BenchmarkEnv env) {
    Table spark =
        env.table(Arm.SPARK).orElseThrow(() -> new BenchmarkException("spark arm table missing"));
    Table fusion =
        env.table(Arm.FUSION).orElseThrow(() -> new BenchmarkException("fusion arm table missing"));
    Rollback.toS0(spark, fusion);
    LOG.info(
        "Both arms rolled back to S0. Set run.id to a new value (for example {}-{}) before the"
            + " next run; results of run {} stay under its run id.",
        env.config().get("run.id"),
        System.currentTimeMillis() / 1000,
        env.config().get("run.id"));
  }

  private static InputFile s0Input(BenchmarkEnv env) {
    return env.io().newInputFile(env.inputPath("lineitem.tbl"));
  }

  private static Arm arm(Map<String, String> args) {
    String arm = args.get("arm");
    if (arm == null) {
      throw new BenchmarkException("This mode needs --arm spark|fusion");
    }
    return Arm.parse(arm);
  }

  private static String emptyToNull(String value) {
    return value == null || value.isEmpty() ? null : value;
  }

  static Map<String, String> parseArgs(String[] args) {
    Map<String, String> parsed = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      switch (args[i]) {
        case "--load":
        case "--ingestion":
        case "--compaction":
        case "--query":
        case "--stop":
        case "--rollback":
        case "--check":
        case "--run":
          if (parsed.containsKey("mode")) {
            throw new BenchmarkException("Only one mode per invocation");
          }
          parsed.put("mode", args[i].substring(2));
          break;
        case "--arm":
        case "--out":
        case "--config":
          if (i + 1 >= args.length) {
            throw new BenchmarkException(args[i] + " needs a value");
          }
          parsed.put(args[i].substring(2), args[++i]);
          break;
        default:
          throw new BenchmarkException("Unknown argument " + args[i]);
      }
    }
    return parsed;
  }
}

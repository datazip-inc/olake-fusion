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

package io.olake.fusion.perf.regression;

import io.olake.fusion.perf.core.CompactionResult;
import io.olake.fusion.perf.core.CompactionType;
import io.olake.fusion.perf.core.Dataset;
import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.PerfEnv;
import io.olake.fusion.perf.core.PerfException;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Entry point of the compaction performance regression test.
 *
 * <pre>
 *   --regression     check the dataset (regression.dataset-metadata and
 *                    regression.dataset-snapshot-id; the integrity check), run regression.type once
 *                    from its Sn and give the verdict against the baseline
 *   --seed           the same, but compared with nothing: the run is one entry of a new baseline
 * Options:
 *   --config FILE          settings (default tools/fusion-perf/config/regression.properties)
 *   --baseline-file FILE   baseline to compare with; required with --regression, and it must be for
 *                          the run's dataset: otherwise ERROR setup, "run the workflow's seed"
 *   --baseline-out FILE    where the updated baseline is written, only on exit code 0
 *   --summary-file FILE    the result tables are appended here (for example $GITHUB_STEP_SUMMARY)
 *   --results-dir DIR      results.json with every run, and each run's logs under logs/runs
 *                          (default target/perf-results)
 * </pre>
 *
 * <p>The report (see {@link Report}) follows the integration tests' layout: a header with the
 * counts and the wall time, then two tables (see {@link ResultTable}), per type (Lite, Medium,
 * Full) the baseline's medians above the current run. Runs: the verdict, the duration, TPC-H Q1's
 * latency after the run (with {@code query.spark-connect-url}; Q1 is not run at Sn), the executors
 * that ran during the run and the OOM-killed ones. Resources (with {@code k8s.kubectl}): the
 * executors' core-seconds (requested cores times their running time inside the run), the executors'
 * CPU-seconds (what they actually used, waiting not counted), the driver's CPU-seconds, and the
 * peak and average memory working set of the driver, of the executors and of both together, sampled
 * every 5 s from the kubelet's cAdvisor metrics. Latencies and resources are for information; they
 * never change the exit code, and a value that cannot be read is "-". Every error follows the
 * tables with its run's executor pods and logs; each run's optimizer logs are copied to {@code
 * logs/runs/<type>/} of the results directory.
 *
 * <p>Exit codes: 0 pass, 1 regression, 2 error or inconclusive (no verdict). One verdict per type
 * (see {@link Verdict}): {@code PASS}, {@code IMPROVED} (faster than the baseline median times 1 -
 * {@code regression.margin}; also a {@code ::notice} on GitHub) and {@code SEED} give 0, {@code
 * FAIL} (slower than the baseline median times 1 + {@code regression.margin}) gives 1, {@code
 * INCONCLUSIVE} (with PERF_MACHINE_CLASS: a FAIL on a slow machine, or any verdict on a fast
 * machine or one with no CPU benchmark score; also a {@code ::warning} on GitHub) gives 2, and
 * {@code ERROR <type>} (the Fusion run failed, was skipped, timed out, committed nothing or more
 * than once, or Q1 after it failed) or {@code ERROR setup} (settings, stack, baseline file, or
 * "integrity of setup failed" when the Sn metadata file is missing, Sn is not its current snapshot,
 * or a file Sn references is missing, or the baseline is missing, empty or for another dataset)
 * gives 2. On 1 or 2 no baseline is written. A FAIL on a normal machine is final: there is no
 * retry. With {@code regression.runs-location}, each run writes its files under its own location
 * there, deleted when the exit code is 0 and kept otherwise.
 *
 * <p>CI is {@code .github/workflows/performance-regression.yml}; its header lists the repository
 * variables. Run it locally the same way, from the repository root, with Docker and JDK 17 (the
 * dataset built once with {@code scripts/build_dataset.sh}, here into the stack's MinIO; the script
 * needs the stack's MinIO up and the bucket {@code warehouse}):
 *
 * <pre>
 *   make integration-test-build integration-test-images
 *   ./mvnw -q -Pfusion-perf,skip-dashboard-build -Drat.skip=true -DskipTests -pl tools/fusion-perf \
 *     package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
 *   perf() { java --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
 *     -cp "tools/fusion-perf/target/classes:$(cat tools/fusion-perf/target/classpath.txt)" \
 *     io.olake.fusion.perf.regression.Main --config /tmp/perf.properties "$@"; }
 *   export TEST_SPARK_OPTIMIZER_PROPERTIES=tools/fusion-perf/config/spark-optimizer.yaml
 *   TEST_SPARK_CONNECT_MEMORY=4g ./integration-tests/scripts/stack.sh up --core --spark-connect
 *   AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=password tools/fusion-perf/scripts/build_dataset.sh \
 *     --location s3://warehouse/perf/datasets/local-1/ --s3-endpoint http://localhost:19000
 *   perf --seed --baseline-out /tmp/perf-baseline.json
 *   ./integration-tests/scripts/stack.sh down --keep-storage     # MinIO keeps the dataset
 *   TEST_SPARK_CONNECT_MEMORY=4g ./integration-tests/scripts/stack.sh up --core --spark-connect
 *   perf --regression --baseline-file /tmp/perf-baseline.json
 * </pre>
 *
 * <p>{@code /tmp/perf.properties} is {@code config/regression.properties} with {@code
 * regression.type} set to the type to measure, and {@code regression.dataset-metadata} and {@code
 * regression.dataset-snapshot-id} set to the two values the script prints. Each run registers its
 * table under a new name, so one stack can run the test several times.
 */
public final class Main {
  private static final Logger LOG = LoggerFactory.getLogger(Main.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private Main() {}

  public static void main(String[] args) {
    System.exit(run(args));
  }

  static int run(String[] args) {
    Map<String, String> options = new HashMap<>();
    String mode = null;
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (arg.equals("--regression") || arg.equals("--seed")) {
        mode = arg.substring(2);
      } else if (arg.startsWith("--") && i + 1 < args.length) {
        options.put(arg.substring(2), args[++i]);
      } else {
        System.err.println("Unknown argument: " + arg);
        return 2;
      }
    }
    if (mode == null) {
      System.err.println("Give --regression or --seed");
      return 2;
    }
    Path summary = path(options, "summary-file", null);
    Path resultsDir = path(options, "results-dir", "target/perf-results");

    long started = System.currentTimeMillis();
    List<Verdict> verdicts = new ArrayList<>();
    RegressionRun.Results results = null;
    Baseline baseline = Baseline.empty();
    try {
      PerfConfig config =
          PerfConfig.load(
              path(options, "config", "tools/fusion-perf/config/regression.properties"));
      RegressionSettings settings = RegressionSettings.from(config);
      try (PerfEnv env = new PerfEnv(config)) {
        RegressionRun run = new RegressionRun(env, settings);
        Dataset dataset = settings.dataset();
        dataset.verify(env.io());
        boolean seed = mode.equals("seed");
        if (seed) {
          baseline = Baseline.empty(dataset);
        } else {
          baseline = requiredBaseline(path(options, "baseline-file", null), dataset);
        }
        results = run.compactDataset(dataset, runId());
        verdicts.addAll(
            seed
                ? run.seedVerdicts(results.types())
                : run.verdicts(results.types(), baseline, machine()));
        int exitCode = Verdict.exitCode(verdicts);
        Path baselineOut = path(options, "baseline-out", null);
        if (baselineOut != null && exitCode == 0) {
          run.updatedBaseline(
                  baseline,
                  results,
                  env("GITHUB_SHA", "local"),
                  Instant.now().toString(),
                  cpuBench(),
                  env("PERF_MACHINE", null))
              .write(baselineOut);
        }
        // A passing run's files are not needed any more; a failed run's are kept to look into.
        if (exitCode == 0) {
          run.deleteRunFiles(results);
        }
      }
    } catch (PerfException e) {
      LOG.error("Setup failed: {}", e.getMessage());
      verdicts.add(Verdict.setupError(e.getMessage()));
    } catch (RuntimeException e) {
      LOG.error("Setup failed", e);
      verdicts.add(Verdict.setupError(e.getClass().getSimpleName() + ": " + e.getMessage()));
    }
    int exitCode = Verdict.exitCode(verdicts);
    report(verdicts, baseline, results, exitCode, summary, resultsDir, started);
    if ("true".equals(env("GITHUB_ACTIONS", null))) {
      verdicts.stream()
          .filter(verdict -> verdict.outcome() == Verdict.Outcome.IMPROVED)
          .forEach(
              verdict ->
                  System.out.println("::notice title=Faster than the baseline::" + verdict.line()));
      verdicts.stream()
          .filter(verdict -> verdict.outcome() == Verdict.Outcome.INCONCLUSIVE)
          .forEach(
              verdict -> System.out.println("::warning title=Inconclusive::" + verdict.line()));
    }
    return exitCode;
  }

  /**
   * The baseline to compare with: it must exist, hold runs and be for the dataset of this run.
   *
   * @throws PerfException naming what is wrong; the seed is the only way to create a baseline
   */
  private static Baseline requiredBaseline(Path file, Dataset dataset) {
    Baseline baseline =
        file == null
            ? Baseline.empty()
            : Baseline.read(file)
                .orElseThrow(
                    () -> new PerfException("no baseline (" + file + "): run the workflow's seed"));
    if (baseline.isEmpty()) {
      throw new PerfException("the baseline holds no runs: run the workflow's seed");
    }
    if (!baseline.isFor(dataset)) {
      Dataset other = baseline.dataset();
      throw new PerfException(
          "the baseline is for another dataset ("
              + (other == null
                  ? "none named"
                  : other.snMetadataLocation() + " at snapshot " + other.snSnapshotId())
              + "): run the workflow's seed");
    }
    return baseline;
  }

  /**
   * The machine's CPU benchmark against the baseline's (PERF_MACHINE_CLASS: normal, slow, fast or
   * unknown, set by the workflow), or null when not set: the verdict then does not check it.
   */
  private static Verdict.Machine machine() {
    String value = env("PERF_MACHINE_CLASS", null);
    try {
      return value == null ? null : Verdict.Machine.valueOf(value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      LOG.warn("PERF_MACHINE_CLASS is not normal, slow, fast or unknown: {}", value);
      return Verdict.Machine.UNKNOWN;
    }
  }

  /** The machine's CPU benchmark score (PERF_CPU_BENCH, MB/s), or null when not set. */
  private static Double cpuBench() {
    String value = env("PERF_CPU_BENCH", null);
    try {
      return value == null ? null : Double.valueOf(value);
    } catch (NumberFormatException e) {
      LOG.warn("PERF_CPU_BENCH is not a number: {}", value);
      return null;
    }
  }

  /**
   * Prints the report, in the integration tests' style: a header with the counts and the wall time,
   * the runs and resources tables, then every error with the logs that cover it. Appends the tables
   * and errors to the summary file, copies each run's optimizer logs into its own directory and
   * writes results.json.
   */
  private static void report(
      List<Verdict> verdicts,
      Baseline baseline,
      RegressionRun.Results results,
      int exitCode,
      Path summary,
      Path resultsDir,
      long started) {
    List<CompactionResult> types = results == null ? List.of() : results.types();
    Map<CompactionType, Path> logs = collectLogs(types, resultsDir);
    ResultTable table = ResultTable.of(results, verdicts, baseline);
    System.out.print(
        Report.text(verdicts, types, table, logs, System.currentTimeMillis() - started));
    try {
      if (summary != null && !verdicts.isEmpty()) {
        Files.writeString(
            summary,
            Report.markdown(verdicts, table, exitCode),
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND);
      }
      ObjectNode root = MAPPER.createObjectNode().put("exitCode", exitCode);
      ArrayNode runs = root.putArray("runs");
      for (CompactionResult result : types) {
        ObjectNode run =
            runs.addObject()
                .put("type", result.type().name().toLowerCase(Locale.ROOT))
                .put("processId", result.processId())
                .put("durationMs", result.durationMs())
                .put("queryMs", result.queryMs())
                .put("error", result.error());
        if (result.resources() != null) {
          Baseline.putResources(run.putObject("resources"), result.resources());
          ArrayNode pods = run.putArray("executorPods");
          result.resources().executorPods().forEach(pods::add);
        }
      }
      ArrayNode lines = root.putArray("verdicts");
      verdicts.forEach(verdict -> lines.add(verdict.line()));
      Files.createDirectories(resultsDir);
      Files.writeString(
          resultsDir.resolve("results.json"),
          MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(root));
    } catch (IOException e) {
      LOG.error("Failed to write the summary or results: {}", e.getMessage());
    }
  }

  /**
   * Copies each run's optimizer logs (AMS writes one directory per process under {@code
   * $TEST_LOG_DIR/compaction}, as the stack mounts it) to {@code logs/runs/<type>/} of the results
   * directory, which CI uploads. Best effort: a type whose logs cannot be copied has no entry.
   */
  private static Map<CompactionType, Path> collectLogs(
      List<CompactionResult> results, Path resultsDir) {
    Path compaction = Path.of(env("TEST_LOG_DIR", "/tmp/fusion-test-logs")).resolve("compaction");
    Map<CompactionType, Path> collected = new EnumMap<>(CompactionType.class);
    for (CompactionResult result : results) {
      if (result.processId() == null) {
        continue;
      }
      Path from = compaction.resolve(result.processId());
      Path into =
          resultsDir
              .resolve("logs")
              .resolve("runs")
              .resolve(ResultTable.name(result.type()))
              .resolve("compaction")
              .resolve(result.processId());
      try (Stream<Path> files = Files.list(from)) {
        Files.createDirectories(into);
        for (Path file : (Iterable<Path>) files.filter(Files::isRegularFile)::iterator) {
          Files.copy(file, into.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
        }
        collected.put(result.type(), into.getParent().getParent());
      } catch (IOException e) {
        LOG.warn(
            "Could not collect the logs of {} run {}: {}",
            result.type(),
            result.processId(),
            e.getMessage());
      }
    }
    return collected;
  }

  /**
   * PERF_RUN_ID (CI sets one per job), else the workflow run and attempt, else a local timestamp;
   * names the run's table and its folder under regression.runs-location.
   */
  private static String runId() {
    String id = env("PERF_RUN_ID", null);
    if (id != null) {
      return id;
    }
    String run = env("GITHUB_RUN_ID", null);
    return run == null
        ? "local-" + System.currentTimeMillis()
        : run + "-" + env("GITHUB_RUN_ATTEMPT", "1");
  }

  private static Path path(Map<String, String> options, String key, String defaultValue) {
    String value = options.getOrDefault(key, defaultValue);
    return value == null ? null : Path.of(value);
  }

  private static String env(String key, String defaultValue) {
    String value = System.getenv(key);
    return value == null || value.isEmpty() ? defaultValue : value;
  }
}

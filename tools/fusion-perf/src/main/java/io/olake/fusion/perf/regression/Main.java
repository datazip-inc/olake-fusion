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
import io.olake.fusion.perf.core.Dataset;
import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.PerfEnv;
import io.olake.fusion.perf.core.PerfException;
import io.olake.fusion.perf.core.Workload;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Entry point of the compaction performance regression test.
 *
 * <pre>
 *   --prepare        load S0 and ingest sets 1..n into table.name (needs --inputs)
 *   --regression     run each type once from Sn and give the verdict: on the dataset
 *                    regression.dataset when set (after the integrity check), otherwise on the
 *                    --prepare table
 *   --all            --prepare, then --regression on that table
 *   --build-dataset  manual, offline: write dataset regression.dataset from dataset.* (needs
 *                    --inputs)
 * Options:
 *   --config FILE          settings (default tools/fusion-perf/config/regression.properties)
 *   --inputs DIR           output of scripts/prepare_inputs.py
 *   --baseline-file FILE   baseline to compare with; missing file: first run
 *   --baseline-out FILE    where the updated baseline is written, only on exit code 0
 *   --summary-file FILE    the verdict lines are appended here (for example $GITHUB_STEP_SUMMARY)
 *   --results-dir DIR      results.json with every run (default target/perf-results)
 * </pre>
 *
 * <p>Exit codes: 0 pass, 1 regression, 2 error (no verdict).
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
      if (arg.equals("--prepare")
          || arg.equals("--regression")
          || arg.equals("--all")
          || arg.equals("--build-dataset")) {
        mode = arg.substring(2);
      } else if (arg.startsWith("--") && i + 1 < args.length) {
        options.put(arg.substring(2), args[++i]);
      } else {
        System.err.println("Unknown argument: " + arg);
        return 2;
      }
    }
    if (mode == null) {
      System.err.println("Give --prepare, --regression, --all or --build-dataset");
      return 2;
    }
    Path summary = path(options, "summary-file", null);
    Path resultsDir = path(options, "results-dir", "target/perf-results");

    List<Verdict> verdicts = new ArrayList<>();
    List<CompactionResult> results = List.of();
    try {
      PerfConfig config =
          PerfConfig.load(
              path(options, "config", "tools/fusion-perf/config/regression.properties"));
      RegressionSettings settings = RegressionSettings.from(config);
      try (PerfEnv env = new PerfEnv(config)) {
        RegressionRun run = new RegressionRun(env, settings);
        if (mode.equals("build-dataset")) {
          DatasetBuild.build(
              env,
              settings,
              Workload.from(config, "dataset"),
              config.require("dataset.generator"),
              env("PERF_TOOL_COMMIT", "unknown"),
              inputs(options));
        }
        if (mode.equals("all") && settings.dataset().isPresent()) {
          throw new PerfException(
              "--all runs on the --prepare table; leave regression.dataset empty or use --regression");
        }
        if (mode.equals("prepare") || mode.equals("all")) {
          run.prepare(inputs(options), Workload.from(config, "regression").sets());
        }
        if (mode.equals("regression") || mode.equals("all")) {
          Optional<Dataset> dataset =
              settings.dataset().map(id -> checkedDataset(env, settings, id));
          Workload workload =
              dataset.map(Dataset::workload).orElseGet(() -> Workload.from(config, "regression"));
          Map<String, String> fingerprint =
              RegressionSettings.fingerprint(
                  workload, settings.dataset(), env("PERF_ENVIRONMENT", "local"));
          Path baselineFile = path(options, "baseline-file", null);
          Baseline baseline =
              baselineFile == null
                  ? Baseline.empty(fingerprint)
                  : Baseline.read(baselineFile).orElse(Baseline.empty(fingerprint));
          results =
              dataset.isPresent()
                  ? run.compactDataset(dataset.get(), runId())
                  : run.compactEachType(workload.sets());
          verdicts.addAll(run.verdicts(results, baseline, fingerprint));
          Path baselineOut = path(options, "baseline-out", null);
          if (baselineOut != null && Verdict.exitCode(verdicts) == 0) {
            run.updatedBaseline(
                    baseline,
                    results,
                    fingerprint,
                    env("GITHUB_SHA", "local"),
                    Instant.now().toString())
                .write(baselineOut);
          }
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
    report(verdicts, results, exitCode, summary, resultsDir);
    return exitCode;
  }

  /** Prints the verdict lines, appends them to the summary file and writes results.json. */
  private static void report(
      List<Verdict> verdicts,
      List<CompactionResult> results,
      int exitCode,
      Path summary,
      Path resultsDir) {
    StringBuilder text = new StringBuilder();
    verdicts.forEach(verdict -> text.append(verdict.line()).append('\n'));
    System.out.print(text);
    try {
      if (summary != null && !verdicts.isEmpty()) {
        Files.writeString(
            summary,
            "## Compaction performance regression\n\n```\n"
                + text
                + "```\n\nExit code "
                + exitCode
                + "\n",
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND);
      }
      ObjectNode root = MAPPER.createObjectNode().put("exitCode", exitCode);
      ArrayNode runs = root.putArray("runs");
      for (CompactionResult result : results) {
        runs.addObject()
            .put("type", result.type().name().toLowerCase(Locale.ROOT))
            .put("processId", result.processId())
            .put("durationMs", result.durationMs())
            .put("error", result.error());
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

  /** Reads the dataset's description and runs the integrity check; nothing is written. */
  private static Dataset checkedDataset(PerfEnv env, RegressionSettings settings, String id) {
    Dataset dataset = Dataset.read(env.io(), settings.datasetLocation() + Dataset.FILE_NAME);
    if (!dataset.id().equals(id)) {
      throw new PerfException(
          "integrity of setup failed: "
              + Dataset.FILE_NAME
              + " under "
              + settings.datasetLocation()
              + " describes dataset "
              + dataset.id());
    }
    dataset.verify(env.io());
    return dataset;
  }

  private static Path inputs(Map<String, String> options) {
    Path inputs = path(options, "inputs", null);
    if (inputs == null) {
      throw new PerfException("--prepare and --build-dataset need --inputs DIR");
    }
    return inputs;
  }

  /** The workflow run (and attempt), or a local timestamp; names the run's table and directory. */
  private static String runId() {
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

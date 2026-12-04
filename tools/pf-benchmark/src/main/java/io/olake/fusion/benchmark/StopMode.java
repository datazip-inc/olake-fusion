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

import org.apache.iceberg.io.FileIO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** --stop --out: ends the run and hands over its results (R10). */
final class StopMode {
  private static final Logger LOG = LoggerFactory.getLogger(StopMode.class);
  private static final String ACTIVE_JOB_PODS =
      "{range .items[*]}{.metadata.labels.job-name},{.metadata.labels.component},"
          + "{.status.startTime}{\"\\n\"}{end}";

  private static final long FUSION_WAIT_STEP_MS = 5000;

  private StopMode() {}

  /** @return true when no job had to be deleted */
  static boolean run(BenchmarkEnv env, Path outDir) throws InterruptedException {
    BenchmarkConfig config = env.config();
    Kubectl kubectl = new Kubectl(config.get("kubernetes.namespace", "pf-benchmark"));
    long timeoutMs = config.getLong("stop.timeout-seconds", 10) * 1000;

    // jobs already running keep going (orphaned); the query pods stop with their Deployments
    kubectl.run("delete", "cronjob", "-l", Kubectl.SELECTOR, "--cascade=orphan");
    kubectl.run("delete", "deployment", "-l", Kubectl.SELECTOR, "--wait=false");
    env.table(Arm.FUSION).ifPresent(StopTables::disableFusion);

    List<String> running = activeJobPods(kubectl);
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (!running.isEmpty() && System.currentTimeMillis() < deadline) {
      Thread.sleep(1000);
      running = activeJobPods(kubectl);
    }
    List<String> deleted = new ArrayList<>();
    for (String pod : running) {
      String[] fields = pod.split(",", -1);
      kubectl.run("delete", "job", fields[0], "--wait=false");
      deleted.add(fields[0]);
      failedCompactionRow(pod, Instant.now())
          .ifPresent(row -> env.compactions(Arm.SPARK).append(CsvRows.compaction(row)));
    }

    recordFusionRuns(env);
    ResultsMerger.merge(env.io(), env.runDir());
    Map<String, Integer> setsApplied = new HashMap<>();
    for (Arm arm : Arm.values()) {
      setsApplied.put(arm.id(), env.table(arm).map(LastAppliedSet::read).orElse(0));
    }
    String report = Report.render(config.describe(), setsApplied, deleted);
    write(env.io(), env.runDir() + "/report.txt", report);

    try {
      Files.createDirectories(outDir);
      for (String name : List.of("queries.csv", "compactions.csv", "report.txt")) {
        String source = env.runDir() + "/" + name;
        if (ResultsFile.exists(env.io(), source)) {
          Files.write(
              outDir.resolve(name),
              (String.join("\n", ResultsFile.readLines(env.io(), source)) + "\n")
                  .getBytes(StandardCharsets.UTF_8));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write results to " + outDir, e);
    }
    LOG.info(
        "Run {} stopped; results in {}; jobs deleted: {}", config.get("run.id"), outDir, deleted);
    return deleted.isEmpty();
  }

  /**
   * Records the Fusion Runs that ended after the query pod's last poll, including a Run closed by
   * disabling optimization (R10). Best effort: without Fusion, the stop still completes.
   */
  private static void recordFusionRuns(BenchmarkEnv env) throws InterruptedException {
    BenchmarkConfig config = env.config();
    try {
      FusionApi fusion = FusionApi.fromEnv(config);
      String catalog = config.require("fusion.catalog");
      FusionPoller poller = new FusionPoller(env);
      finishFusionRuns(
          () -> fusion.optimizingProcesses(catalog, env.tableId()),
          poller::poll,
          Duration.ofSeconds(config.getLong("stop.fusion-timeout-seconds", 120)),
          Thread::sleep);
    } catch (BenchmarkException e) {
      LOG.warn(
          "Final Fusion poll failed ({}); Fusion Runs after the last query firing are missing",
          e.getMessage());
    }
  }

  /** The FAILED row for a deleted Spark compaction job pod ("job,component,startTime"). */
  static Optional<CompactionRow> failedCompactionRow(String podLine, Instant now) {
    String[] fields = podLine.split(",", -1);
    if (!"compaction".equals(fields[1])) {
      return Optional.empty();
    }
    if (fields[2].isEmpty()) {
      // the pod never started: no compaction ran, so there is no run to record
      return Optional.empty();
    }
    return Optional.of(
        new CompactionRow(
            Arm.SPARK.id(), Instant.parse(fields[2]), now, "FAILED", null, null, null));
  }

  /** Waits for an unfinished Fusion Run to end, then records the Fusion Runs once (R10). */
  static void finishFusionRuns(
      Supplier<String> processesJson, Runnable poll, Duration timeout, Sleeper sleeper)
      throws InterruptedException {
    long waited = 0;
    while (waited < timeout.toMillis() && FusionRunRows.hasUnfinished(processesJson.get())) {
      long step = Math.min(FUSION_WAIT_STEP_MS, timeout.toMillis() - waited);
      sleeper.sleep(step);
      waited += step;
    }
    poll.run();
  }

  /** Thread.sleep, replaceable in tests. */
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  private static List<String> activeJobPods(Kubectl kubectl) {
    return Kubectl.lines(
        kubectl.run(
            "get",
            "pods",
            "-l",
            Kubectl.SELECTOR + ",component in (ingestion,compaction)",
            // every job pod not yet finished, including Pending ones that would start later
            "--field-selector=status.phase!=Succeeded,status.phase!=Failed",
            "-o",
            "jsonpath=" + ACTIVE_JOB_PODS));
  }

  private static void write(FileIO io, String path, String text) {
    try (OutputStream out = io.newOutputFile(path).createOrOverwrite()) {
      out.write(text.getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write " + path, e);
    }
  }
}

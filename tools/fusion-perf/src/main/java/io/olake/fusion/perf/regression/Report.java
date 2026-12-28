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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The run's report, laid out like the integration tests': a header with the counts and the wall
 * time, the result tables, then every error with the logs that cover it.
 */
final class Report {
  private Report() {}

  /** The report for the log. */
  static String text(
      List<Verdict> verdicts,
      List<CompactionResult> results,
      ResultTable table,
      Map<CompactionType, Path> logs,
      long wallMillis) {
    String runs = table.isEmpty() ? "" : table.runsText();
    String resources = table.isEmpty() ? "" : table.resourcesText();
    int width =
        Stream.of(runs, resources).flatMap(String::lines).mapToInt(String::length).max().orElse(0);
    String header = header(verdicts, wallMillis);
    String rule = "-".repeat(Math.max(width, header.length() + 1));

    StringBuilder out = new StringBuilder("\n").append(rule).append('\n');
    out.append(' ').append(header).append('\n').append(rule).append('\n');
    if (!table.isEmpty()) {
      out.append(" Runs\n").append(runs).append(rule).append('\n');
      out.append(" Resources\n").append(resources).append(rule).append('\n');
    }
    for (Verdict verdict : verdicts) {
      if (verdict.outcome() == Verdict.Outcome.ERROR) {
        out.append(errorDetail(verdict, results, logs));
      }
    }
    return out.toString();
  }

  /** The tables and errors for the job summary. */
  static String markdown(List<Verdict> verdicts, ResultTable table, int exitCode) {
    String errors =
        verdicts.stream()
            .filter(
                verdict ->
                    verdict.outcome() == Verdict.Outcome.ERROR
                        || verdict.outcome() == Verdict.Outcome.INCONCLUSIVE)
            .map(Verdict::line)
            .collect(Collectors.joining("\n"));
    return "## Compaction performance regression\n\n"
        + (table.isEmpty() ? "" : table.markdown() + "\n")
        + (errors.isEmpty() ? "" : "```\n" + errors + "\n```\n\n")
        + "Exit code "
        + exitCode
        + "\n";
  }

  /**
   * {@code Fusion compaction performance: 3 types, 2 passed, 1 regressed, 0 inconclusive, 0 errors,
   * 9m 12s}.
   */
  private static String header(List<Verdict> verdicts, long wallMillis) {
    long types = verdicts.stream().filter(verdict -> verdict.type() != null).count();
    long regressed = count(verdicts, Verdict.Outcome.FAIL);
    long inconclusive = count(verdicts, Verdict.Outcome.INCONCLUSIVE);
    long errors = count(verdicts, Verdict.Outcome.ERROR);
    long passed = verdicts.size() - regressed - inconclusive - errors;
    return String.format(
        "Fusion compaction performance: %d types, %d passed, %d regressed, %d inconclusive, %d"
            + " errors, %s wall time",
        types, passed, regressed, inconclusive, errors, time(wallMillis));
  }

  private static long count(List<Verdict> verdicts, Verdict.Outcome outcome) {
    return verdicts.stream().filter(verdict -> verdict.outcome() == outcome).count();
  }

  /** An error's message, the run's executor pods and every log collected for it. */
  private static String errorDetail(
      Verdict verdict, List<CompactionResult> results, Map<CompactionType, Path> logs) {
    StringBuilder out = new StringBuilder("\n").append(verdict.line()).append('\n');
    if (verdict.type() == null) {
      return out.toString();
    }
    CompactionResult result =
        results.stream().filter(r -> r.type() == verdict.type()).findFirst().orElse(null);
    if (result != null && result.processId() != null) {
      out.append("  process ").append(result.processId()).append('\n');
    }
    if (result != null && result.resources() != null) {
      List<String> pods = result.resources().executorPods();
      if (!pods.isEmpty()) {
        out.append("  executor pods (logs/pods/<pod>.log once the stack's logs are collected):\n");
        pods.forEach(pod -> out.append("    ").append(pod).append('\n'));
      }
    }
    Path dir = logs.get(verdict.type());
    if (dir != null) {
      out.append("  logs (").append(dir.toAbsolutePath()).append("):\n");
      for (Path file : walk(dir)) {
        out.append("    ").append(dir.relativize(file)).append('\n');
      }
    }
    return out.toString();
  }

  private static List<Path> walk(Path dir) {
    try (Stream<Path> paths = Files.walk(dir)) {
      return paths.filter(Files::isRegularFile).sorted().collect(Collectors.toList());
    } catch (IOException e) {
      return List.of();
    }
  }

  /** {@code 8m 16s}, or {@code 56s} under a minute. */
  static String time(long millis) {
    long seconds = Math.round(millis / 1000.0);
    return seconds < 60 ? seconds + "s" : String.format("%dm %02ds", seconds / 60, seconds % 60);
  }
}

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
import io.olake.fusion.perf.core.ResourceUsage;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Function;

/**
 * The results as two tables: the runs (verdict, duration, Q1 latency, executors) and their
 * resources (CPU and memory). Per type, the baseline row (each column the median of the baseline's
 * runs that measured it) sits above the current run's row; the runs table starts with Q1 at Sn,
 * before any compaction. Types use OLake-UI's names (Lite, Medium, Full). A cell is "-" when the
 * value was not measured. Rendered as Markdown for the job summary and as plain text for the log.
 */
final class ResultTable {
  private static final String NONE = "-";
  private static final String SN = "Sn (no compaction)";
  private static final List<String> RUNS_HEADER =
      List.of(
          "Run type",
          "Row",
          "Verdict",
          "Duration (s)",
          "Q1 after (s)",
          "Executors",
          "Executors OOM-killed");
  private static final List<String> RESOURCES_HEADER =
      List.of(
          "Run type",
          "Row",
          "Executor core-seconds",
          "Driver CPU-seconds",
          "Driver memory peak (MiB)",
          "Driver memory avg (MiB)",
          "Executor memory peak, one pod (MiB)",
          "Executor memory avg, all pods (MiB)",
          "Total memory peak (MiB)",
          "Total memory avg (MiB)");

  private final List<List<String>> runs;
  private final List<List<String>> resources;

  private ResultTable(List<List<String>> runs, List<List<String>> resources) {
    this.runs = runs;
    this.resources = resources;
  }

  /** The tables of a run; {@link #isEmpty} when there are no results. */
  static ResultTable of(RegressionRun.Results results, List<Verdict> verdicts, Baseline baseline) {
    List<List<String>> runs = new ArrayList<>();
    List<List<String>> resources = new ArrayList<>();
    if (results == null || results.types().isEmpty()) {
      return new ResultTable(runs, resources);
    }
    if (results.snQueryMs() != null || baseline.snQueryRuns() > 0) {
      if (baseline.snQueryRuns() > 0) {
        runs.add(
            List.of(
                SN,
                baselineLabel(baseline.snQueryRuns()),
                "",
                NONE,
                seconds(baseline.snQueryMedian().orElse(null)),
                NONE,
                NONE));
      }
      runs.add(
          List.of(
              SN,
              "current",
              "",
              NONE,
              seconds(results.snQueryMs() == null ? null : results.snQueryMs().doubleValue()),
              NONE,
              NONE));
    }
    for (CompactionResult result : results.types()) {
      CompactionType type = result.type();
      int baselineRuns = baseline.runs(type);
      if (baselineRuns > 0) {
        String label = baselineLabel(baselineRuns);
        runs.add(
            List.of(
                name(type),
                label,
                "",
                seconds(baseline.median(type).orElse(null)),
                seconds(baseline.queryMedian(type).orElse(null)),
                count(median(baseline, type, ResourceUsage::executors)),
                count(median(baseline, type, ResourceUsage::executorsOomKilled))));
        resources.add(baselineResources(type, label, baseline));
      }
      runs.add(currentRun(result, verdictOf(type, verdicts), baseline.median(type)));
      resources.add(currentResources(result));
    }
    return new ResultTable(runs, resources);
  }

  boolean isEmpty() {
    return runs.isEmpty();
  }

  /** Both tables as Markdown, for the job summary. */
  String markdown() {
    if (isEmpty()) {
      return "";
    }
    return "### Runs\n\n"
        + markdown(RUNS_HEADER, runs)
        + "\n### Resources\n\n"
        + markdown(RESOURCES_HEADER, resources);
  }

  /** The runs table as plain text, in the integration tests' style. */
  String runsText() {
    return text(RUNS_HEADER, runs);
  }

  /** The resources table as plain text. */
  String resourcesText() {
    return text(RESOURCES_HEADER, resources);
  }

  private static String baselineLabel(int runs) {
    return "baseline (median of " + runs + ")";
  }

  private static List<String> currentRun(
      CompactionResult result, Verdict verdict, Optional<Double> baselineMs) {
    ResourceUsage usage = result.resources();
    return List.of(
        name(result.type()),
        "current",
        verdict(verdict, result, baselineMs),
        seconds(result.durationMs() == null ? null : result.durationMs().doubleValue()),
        seconds(result.queryMs() == null ? null : result.queryMs().doubleValue()),
        usage == null ? NONE : count(usage.executors()),
        usage == null ? NONE : count(usage.executorsOomKilled()));
  }

  private static List<String> baselineResources(
      CompactionType type, String label, Baseline baseline) {
    return List.of(
        name(type),
        label,
        decimal(median(baseline, type, ResourceUsage::executorCoreSeconds)),
        decimal(median(baseline, type, ResourceUsage::driverCpuSeconds)),
        mib(median(baseline, type, memory(ResourceUsage.Memory::driverPeak))),
        mib(median(baseline, type, memory(ResourceUsage.Memory::driverAvg))),
        mib(median(baseline, type, memory(ResourceUsage.Memory::executorPeak))),
        mib(median(baseline, type, memory(ResourceUsage.Memory::executorAvg))),
        mib(median(baseline, type, memory(ResourceUsage.Memory::totalPeak))),
        mib(median(baseline, type, memory(ResourceUsage.Memory::totalAvg))));
  }

  private static List<String> currentResources(CompactionResult result) {
    ResourceUsage usage = result.resources();
    ResourceUsage.Memory memory = usage == null ? null : usage.memory();
    return List.of(
        name(result.type()),
        "current",
        usage == null ? NONE : decimal(usage.executorCoreSeconds()),
        usage == null ? NONE : decimal(usage.driverCpuSeconds()),
        memory == null ? NONE : mib(memory.driverPeak()),
        memory == null ? NONE : mib(memory.driverAvg()),
        memory == null ? NONE : mib(memory.executorPeak()),
        memory == null ? NONE : mib(memory.executorAvg()),
        memory == null ? NONE : mib(memory.totalPeak()),
        memory == null ? NONE : mib(memory.totalAvg()));
  }

  /** The outcome, with the duration's change against the baseline median when there is one. */
  private static String verdict(
      Verdict verdict, CompactionResult result, Optional<Double> baselineMs) {
    if (verdict == null) {
      return NONE;
    }
    String outcome = verdict.outcome().name().replace('_', ' ');
    if (verdict.outcome() == Verdict.Outcome.ERROR
        || result.durationMs() == null
        || baselineMs.isEmpty()
        || baselineMs.get() == 0) {
      return outcome;
    }
    double change = (result.durationMs() - baselineMs.get()) / baselineMs.get() * 100;
    return String.format(Locale.ROOT, "%s %+.1f %%", outcome, change);
  }

  private static Verdict verdictOf(CompactionType type, List<Verdict> verdicts) {
    return verdicts.stream().filter(v -> type == v.type()).findFirst().orElse(null);
  }

  private static Function<ResourceUsage, Long> memory(Function<ResourceUsage.Memory, Long> value) {
    return usage -> usage.memory() == null ? null : value.apply(usage.memory());
  }

  private static Double median(
      Baseline baseline, CompactionType type, Function<ResourceUsage, ? extends Number> metric) {
    return baseline.resourceMedian(type, metric).orElse(null);
  }

  /** Lite, Medium or Full: OLake-UI's names for Minor, Major and Full. */
  static String name(CompactionType type) {
    switch (type) {
      case MINOR:
        return "Lite";
      case MAJOR:
        return "Medium";
      default:
        return "Full";
    }
  }

  private static String seconds(Double millis) {
    return millis == null ? NONE : decimal(millis / 1000);
  }

  private static String mib(Number bytes) {
    return bytes == null ? NONE : decimal(ResourceUsage.mib(bytes.longValue()));
  }

  /** A count: whole, or with one decimal for a median between two counts; "-" for null. */
  private static String count(Number value) {
    if (value == null) {
      return NONE;
    }
    double number = value.doubleValue();
    return number == Math.rint(number) ? String.valueOf((long) number) : decimal(number);
  }

  /** One decimal; "-" for null. */
  private static String decimal(Number value) {
    return value == null ? NONE : String.format(Locale.ROOT, "%.1f", value.doubleValue());
  }

  /** A Markdown table with padded columns, so it also reads as plain text. */
  private static String markdown(List<String> header, List<List<String>> rows) {
    int[] widths = widths(header, rows);
    StringBuilder out = new StringBuilder();
    markdownLine(out, header, widths);
    List<String> rule = new ArrayList<>();
    for (int width : widths) {
      rule.add("-".repeat(width));
    }
    markdownLine(out, rule, widths);
    rows.forEach(row -> markdownLine(out, row, widths));
    return out.toString();
  }

  private static void markdownLine(StringBuilder out, List<String> cells, int[] widths) {
    out.append('|');
    for (int i = 0; i < cells.size(); i++) {
      out.append(' ').append(pad(cells.get(i), widths[i])).append(" |");
    }
    out.append('\n');
  }

  /**
   * Columns two spaces apart under an upper-case header, as the integration tests print theirs; no
   * line ends in spaces.
   */
  private static String text(List<String> header, List<List<String>> rows) {
    List<String> upper = new ArrayList<>();
    header.forEach(cell -> upper.add(cell.toUpperCase(Locale.ROOT)));
    int[] widths = widths(upper, rows);
    StringBuilder out = new StringBuilder();
    textLine(out, upper, widths);
    rows.forEach(row -> textLine(out, row, widths));
    return out.toString();
  }

  private static void textLine(StringBuilder out, List<String> cells, int[] widths) {
    StringBuilder line = new StringBuilder();
    for (int i = 0; i < cells.size(); i++) {
      line.append(i == 0 ? "" : "  ").append(pad(cells.get(i), widths[i]));
    }
    out.append(line.toString().replaceAll("\\s+$", "")).append('\n');
  }

  private static int[] widths(List<String> header, List<List<String>> rows) {
    int[] widths = new int[header.size()];
    for (int i = 0; i < widths.length; i++) {
      widths[i] = header.get(i).length();
      for (List<String> row : rows) {
        widths[i] = Math.max(widths[i], row.get(i).length());
      }
    }
    return widths;
  }

  private static String pad(String cell, int width) {
    return String.format("%-" + width + "s", cell);
  }
}

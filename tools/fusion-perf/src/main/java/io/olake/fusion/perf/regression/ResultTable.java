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
 * The results as one Markdown table: per type, the baseline row (each column the median of the
 * baseline's runs that measured it) above the current run's row. Types use OLake-UI's names (Lite,
 * Medium, Full). A cell is "-" when the value was not measured.
 */
final class ResultTable {
  private static final String NONE = "-";
  private static final List<String> HEADER =
      List.of(
          "Run type",
          "Row",
          "Verdict",
          "Duration (s)",
          "Executors",
          "Executor core-seconds",
          "Executors OOM-killed",
          "Driver CPU-seconds",
          "Driver memory start (MiB)",
          "Driver memory end (MiB)");

  private ResultTable() {}

  /** The table, or an empty string when there are no results. */
  static String render(List<CompactionResult> results, List<Verdict> verdicts, Baseline baseline) {
    if (results.isEmpty()) {
      return "";
    }
    List<List<String>> rows = new ArrayList<>();
    for (CompactionResult result : results) {
      CompactionType type = result.type();
      int runs = baseline.runs(type);
      if (runs > 0) {
        rows.add(baselineRow(type, runs, baseline));
      }
      rows.add(currentRow(result, verdictOf(type, verdicts), baseline.median(type)));
    }
    return markdown(rows);
  }

  private static List<String> baselineRow(CompactionType type, int runs, Baseline baseline) {
    List<String> row = new ArrayList<>();
    row.add(name(type));
    row.add("baseline (median of " + runs + ")");
    row.add("");
    row.add(decimal(baseline.median(type).map(ms -> ms / 1000).orElse(null)));
    row.add(count(median(baseline, type, ResourceUsage::executors)));
    row.add(decimal(median(baseline, type, ResourceUsage::executorCoreSeconds)));
    row.add(count(median(baseline, type, ResourceUsage::executorsOomKilled)));
    row.add(decimal(median(baseline, type, ResourceUsage::driverCpuSeconds)));
    row.add(decimal(median(baseline, type, usage -> mib(usage.driverMemoryStartBytes()))));
    row.add(decimal(median(baseline, type, usage -> mib(usage.driverMemoryEndBytes()))));
    return row;
  }

  private static List<String> currentRow(
      CompactionResult result, Verdict verdict, Optional<Double> baselineMs) {
    List<String> row = new ArrayList<>();
    row.add(name(result.type()));
    row.add("current");
    row.add(verdict(verdict, result, baselineMs));
    row.add(result.durationMs() == null ? NONE : decimal(result.durationMs() / 1000.0));
    ResourceUsage usage = result.resources();
    if (usage == null) {
      for (int i = 0; i < 6; i++) {
        row.add(NONE);
      }
      return row;
    }
    row.add(count(usage.executors()));
    row.add(decimal(usage.executorCoreSeconds()));
    row.add(count(usage.executorsOomKilled()));
    row.add(decimal(usage.driverCpuSeconds()));
    row.add(decimal(mib(usage.driverMemoryStartBytes())));
    row.add(decimal(mib(usage.driverMemoryEndBytes())));
    return row;
  }

  /** The outcome, with the duration's change against the baseline median when there is one. */
  private static String verdict(
      Verdict verdict, CompactionResult result, Optional<Double> baselineMs) {
    if (verdict == null) {
      return NONE;
    }
    String outcome = verdict.outcome().name().replace('_', ' ');
    if (result.durationMs() == null || baselineMs.isEmpty() || baselineMs.get() == 0) {
      return outcome;
    }
    double change = (result.durationMs() - baselineMs.get()) / baselineMs.get() * 100;
    return String.format(Locale.ROOT, "%s %+.1f %%", outcome, change);
  }

  private static Verdict verdictOf(CompactionType type, List<Verdict> verdicts) {
    return verdicts.stream().filter(v -> type == v.type()).findFirst().orElse(null);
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

  private static Double mib(Long bytes) {
    return bytes == null ? null : ResourceUsage.mib(bytes);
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
  private static String markdown(List<List<String>> rows) {
    int[] widths = new int[HEADER.size()];
    for (int i = 0; i < widths.length; i++) {
      widths[i] = HEADER.get(i).length();
      for (List<String> row : rows) {
        widths[i] = Math.max(widths[i], row.get(i).length());
      }
    }
    StringBuilder out = new StringBuilder();
    line(out, HEADER, widths);
    List<String> rule = new ArrayList<>();
    for (int width : widths) {
      rule.add("-".repeat(width));
    }
    line(out, rule, widths);
    rows.forEach(row -> line(out, row, widths));
    return out.toString();
  }

  private static void line(StringBuilder out, List<String> cells, int[] widths) {
    out.append('|');
    for (int i = 0; i < cells.size(); i++) {
      out.append(' ').append(String.format("%-" + widths[i] + "s", cells.get(i))).append(" |");
    }
    out.append('\n');
  }
}

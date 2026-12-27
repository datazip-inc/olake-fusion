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

package io.olake.fusion.server.dashboard.utils;

import io.olake.fusion.server.dashboard.model.HealthHistory;
import io.olake.fusion.server.dashboard.model.OverviewSummary;
import io.olake.fusion.server.dashboard.model.TableListItem;
import io.olake.fusion.server.health.HealthCheckType;
import io.olake.fusion.server.health.HealthStatus;
import io.olake.fusion.server.health.RunHealthSummary;
import io.olake.fusion.server.persistence.HealthHistoryRow;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.table.HealthCheckResult;
import io.olake.fusion.table.HealthCounts;
import io.olake.fusion.table.TableHealth;
import io.olake.fusion.table.descriptor.RunHealthInfo;
import io.olake.fusion.table.descriptor.TableHealthInfo;
import io.olake.fusion.utils.JacksonUtil;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Turns stored health into the APIs' health responses: the health section with a reason per check
 * (APIs 3 and 6), the health history (API 4) and the lake summary (API 1).
 */
public final class HealthInfoUtil {
  /** The key of the score's limits in the history's rules, next to the check ids. */
  public static final String SCORE_RULE = "SCORE";

  private HealthInfoUtil() {}

  /** The health section; a table not checked yet gets status NOT_DETERMINED and no checks. */
  public static TableHealthInfo toInfo(TableHealth health) {
    if (health == null) {
      return new TableHealthInfo(
          null, HealthStatus.NOT_DETERMINED, statusReason(null), null, null, null, List.of(), null);
    }
    return new TableHealthInfo(
        health.score(),
        health.status(),
        statusReason(health),
        suggestedRun(health),
        String.valueOf(health.snapshotId()),
        health.checkedAt(),
        health.checks().stream().map(c -> toCheck(c, health)).collect(Collectors.toList()),
        metrics(health.counts()));
  }

  /**
   * Tables per health tier, with optimizing off, and the oldest check among the tables.
   *
   * @param tables the tables that have a health
   */
  public static OverviewSummary.Health summary(List<DefaultTableRuntime> tables) {
    Map<String, Long> byStatus =
        tables.stream()
            .collect(
                Collectors.groupingBy(
                    t -> HealthStatus.of(t.getTableHealth()), Collectors.counting()));
    Long oldestCheck =
        tables.stream()
            .map(DefaultTableRuntime::getTableHealth)
            .filter(Objects::nonNull)
            .map(TableHealth::checkedAt)
            .min(Comparator.naturalOrder())
            .orElse(null);
    return new OverviewSummary.Health(
        byStatus.getOrDefault(HealthStatus.HEALTHY, 0L),
        byStatus.getOrDefault(HealthStatus.WARNING, 0L),
        byStatus.getOrDefault(HealthStatus.CRITICAL, 0L),
        tables.stream().filter(t -> !t.getOptimizingConfig().isEnabled()).count(),
        oldestCheck);
  }

  /**
   * The run that fixes the check adding the most query time among the checks at Warning or Critical
   * (the "Configure" button on Insights); null when every check is OK.
   */
  public static String suggestedRun(TableHealth health) {
    return health.checks().stream()
        .filter(c -> !HealthStatus.OK.equals(c.status()))
        .filter(c -> HealthCheckType.of(c.check()) != null)
        .max(Comparator.comparingDouble(HealthCheckResult::addedLatency))
        .map(c -> HealthCheckType.of(c.check()).fixedBy(c))
        .orElse(null);
  }

  private static TableHealthInfo.Metrics metrics(HealthCounts counts) {
    return new TableHealthInfo.Metrics(
        counts.getDataSize(),
        counts.getDataFiles(),
        counts.mergeableSmallFiles(),
        counts.getEqualityDeleteFiles(),
        counts.getPositionDeleteFiles());
  }

  /**
   * The health history (API 4): one point per row, oldest first, with the run that committed its
   * snapshot; plus the failed runs and every check's limits.
   */
  public static HealthHistory toHistory(
      List<HealthHistoryRow> rows,
      Map<String, TableProcessMeta> runsBySnapshot,
      int failedRuns,
      boolean olakeCreated) {
    List<HealthHistory.Point> points =
        rows.stream()
            .map(
                row ->
                    new HealthHistory.Point(
                        row.getCommitTime(),
                        String.valueOf(row.getSnapshotId()),
                        row.getOperation(),
                        SnapshotWriter.of(row.getProducer(), olakeCreated).name(),
                        row.getScore(),
                        roundValues(checkValues(row)),
                        toRun(runsBySnapshot.get(String.valueOf(row.getSnapshotId())))))
            .collect(Collectors.toList());
    return new HealthHistory(limits(), failedRuns, points);
  }

  // the score's tier limits, then every check's limits, for the chart's zone lines. Lower is worse
  // for the score: Warning below its warningLimit, Critical below its criticalLimit
  private static Map<String, HealthHistory.Limits> limits() {
    Map<String, HealthHistory.Limits> result = new LinkedHashMap<>();
    result.put(
        SCORE_RULE,
        new HealthHistory.Limits(
            (double) HealthStatus.HEALTHY_SCORE, (double) HealthStatus.WARNING_SCORE));
    for (HealthCheckType check : HealthCheckType.values()) {
      result.put(check.name(), new HealthHistory.Limits(check.warning(), check.critical()));
    }
    return result;
  }

  private static Map<String, Double> roundValues(Map<String, Double> values) {
    Map<String, Double> result = new LinkedHashMap<>();
    values.forEach((check, value) -> result.put(check, value == null ? null : round(value)));
    return result;
  }

  private static HealthHistory.Run toRun(TableProcessMeta meta) {
    return meta == null
        ? null
        : new HealthHistory.Run(
            String.valueOf(meta.getProcessId()),
            meta.getProcessType(),
            toTotals(RunHealthSummary.before(meta.getSummary())),
            toTotals(RunHealthSummary.after(meta.getSummary())));
  }

  private static HealthHistory.Totals toTotals(RunHealthInfo health) {
    return health == null
        ? null
        : new HealthHistory.Totals(health.dataFiles(), health.smallFiles(), health.dataSize());
  }

  /** The checks that are Warning or Critical, worst first. */
  public static List<String> problems(TableHealth health) {
    return problemChecks(health).stream()
        .map(HealthCheckResult::check)
        .collect(Collectors.toList());
  }

  /** The tables list's problems (API 2): each Warning or Critical check with its status. */
  public static List<TableListItem.Problem> listProblems(TableHealth health) {
    return problemChecks(health).stream()
        .map(c -> new TableListItem.Problem(c.check(), c.status()))
        .collect(Collectors.toList());
  }

  private static List<HealthCheckResult> problemChecks(TableHealth health) {
    if (health == null) {
      return List.of();
    }
    return health.checks().stream()
        .filter(c -> !HealthStatus.OK.equals(c.status()))
        .sorted(
            Comparator.comparingInt((HealthCheckResult c) -> HealthStatus.rank(c.status()))
                .thenComparingDouble(HealthCheckResult::addedLatency)
                .reversed())
        .collect(Collectors.toList());
  }

  /**
   * Why the table has its status, in one sentence: the score's tier and the check behind it. A
   * table scoring 80 or more with a Critical check is Warning, and the reason names that check.
   */
  public static String statusReason(TableHealth health) {
    if (health == null) {
      return "Not checked yet.";
    }
    int score = health.score();
    if (score >= HealthStatus.HEALTHY_SCORE) {
      List<String> critical =
          health.checks().stream()
              .filter(c -> HealthStatus.CRITICAL.equals(c.status()))
              .map(c -> checkName(c.check()))
              .collect(Collectors.toList());
      if (!critical.isEmpty()) {
        return String.format(
            "Score %d is %d or more, but %s %s critical, so the table is not Healthy.",
            score, HealthStatus.HEALTHY_SCORE, names(critical), verb(critical, "is", "are"));
      }
      List<String> warning =
          problems(health).stream().map(HealthInfoUtil::checkName).collect(Collectors.toList());
      return String.format(
          "Score %d is %d or more. %s",
          score,
          HealthStatus.HEALTHY_SCORE,
          warning.isEmpty()
              ? "No problems found."
              : String.format(
                  "%s %s attention.", capitalize(names(warning)), verb(warning, "needs", "need")));
    }
    String tier =
        score >= HealthStatus.WARNING_SCORE
            ? String.format(
                "is between %d and %d", HealthStatus.WARNING_SCORE, HealthStatus.HEALTHY_SCORE - 1)
            : String.format("is below %d", HealthStatus.WARNING_SCORE);
    String worst =
        health.checks().stream()
            .filter(c -> c.addedLatency() > 0)
            .max(Comparator.comparingDouble(HealthCheckResult::addedLatency))
            .map(c -> List.of(checkName(c.check())))
            .map(
                name ->
                    String.format(
                        " %s %s the most query time.",
                        capitalize(names(name)), verb(name, "adds", "add")))
            .orElse("");
    // the score is low from several small costs together, while each check is under its limit
    boolean noCheckPastLimit =
        health.checks().stream().allMatch(c -> HealthStatus.OK.equals(c.status()));
    if (!worst.isEmpty() && noCheckPastLimit) {
      worst = worst.substring(0, worst.length() - 1) + "; no single check is past its limit.";
    }
    return String.format("Score %d %s.%s", score, tier, worst);
  }

  // SMALL_FILES -> small files, MEDIUM_FILES -> medium files
  private static String checkName(String check) {
    return check.toLowerCase(Locale.ROOT).replace('_', ' ');
  }

  private static String names(List<String> names) {
    return String.join(" and ", names);
  }

  // check names are plural (small files, equality deletes) except snapshot buildup
  private static String verb(List<String> names, String singular, String plural) {
    return names.size() == 1 && !names.get(0).endsWith("s") ? singular : plural;
  }

  private static String capitalize(String text) {
    return text.isEmpty() ? text : Character.toUpperCase(text.charAt(0)) + text.substring(1);
  }

  /** Rounds a ratio to 4 decimals so the API shows 0.21, not 0.21212121. */
  public static double round(double value) {
    return BigDecimal.valueOf(value).setScale(4, RoundingMode.HALF_UP).doubleValue();
  }

  private static TableHealthInfo.Check toCheck(HealthCheckResult check, TableHealth health) {
    return new TableHealthInfo.Check(
        check.check(),
        check.status(),
        round(check.addedLatency()),
        round(check.value()),
        check.warningLimit(),
        check.criticalLimit(),
        reason(check, health));
  }

  /**
   * The check's reason: its value in words and the limit and, for a problem, why it matters and the
   * run that fixes it. Null for a check this version does not know.
   */
  public static String reason(HealthCheckResult check, TableHealth health) {
    HealthCheckType type = HealthCheckType.of(check.check());
    if (type == null) {
      return null;
    }
    if (HealthStatus.OK.equals(check.status())) {
      boolean warning = check.warningLimit() != null;
      return String.format(
          "%s; under the %s %s limit.",
          type.describeValue(check, health, false),
          type.formatLimit(check, warning ? check.warningLimit() : check.criticalLimit()),
          warning ? "warning" : "critical");
    }
    boolean critical = HealthStatus.CRITICAL.equals(check.status());
    return String.format(
        "%s; %s limit is %s. %s",
        type.describeValue(check, health, true),
        critical ? "critical" : "warning",
        type.formatLimit(check, critical ? check.criticalLimit() : check.warningLimit()),
        type.impact());
  }

  // a history row's check values, by check id, in the order the APIs return checks
  @SuppressWarnings("unchecked")
  private static Map<String, Double> checkValues(HealthHistoryRow row) {
    return JacksonUtil.parseObject(row.getChecks(), LinkedHashMap.class);
  }
}

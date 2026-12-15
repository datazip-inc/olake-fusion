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

import java.util.List;
import java.util.Locale;
import java.util.Optional;

/** The verdict of one type, or of the setup, as one line of the job summary. */
public final class Verdict {
  /** Outcomes; exit code 0 for the first three, 1 for a regression, 2 for an error. */
  public enum Outcome {
    PASS,
    IMPROVED,
    FIRST_RUN,
    FAIL,
    ERROR
  }

  private final CompactionType type;
  private final Outcome outcome;
  private final String line;

  private Verdict(CompactionType type, Outcome outcome, String line) {
    this.type = type;
    this.outcome = outcome;
    this.line = line;
  }

  /**
   * Compares a measured run with the baseline median of its type. While the baseline holds fewer
   * than {@code minRuns} runs of the type, the run is a first run: it passes and joins the
   * baseline, and the line still shows its change against the median of the runs there are.
   */
  public static Verdict of(
      CompactionResult result,
      Optional<Double> baselineMs,
      int baselineRuns,
      int minRuns,
      double margin) {
    String type = name(result.type());
    Optional<String> error = result.errorReason();
    if (error.isPresent()) {
      return new Verdict(result.type(), Outcome.ERROR, "ERROR  " + type + "  " + error.get());
    }
    double current = result.durationMs();
    if (baselineMs.isEmpty()) {
      return new Verdict(
          result.type(),
          Outcome.FIRST_RUN,
          String.format(
              Locale.ROOT,
              "PASS  %s  first run: new baseline (current %.1f s)",
              type,
              current / 1000));
    }
    double baseline = baselineMs.get();
    double change = (current - baseline) / baseline * 100;
    if (baselineRuns < minRuns) {
      return new Verdict(
          result.type(),
          Outcome.FIRST_RUN,
          String.format(
              Locale.ROOT,
              "PASS  %s  first run %d of %d: baseline %.1f s  current %.1f s  %+.1f %%",
              type,
              baselineRuns + 1,
              minRuns,
              baseline / 1000,
              current / 1000,
              change));
    }
    Outcome outcome;
    if (current > baseline * (1 + margin)) {
      outcome = Outcome.FAIL;
    } else if (current < baseline) {
      outcome = Outcome.IMPROVED;
    } else {
      outcome = Outcome.PASS;
    }
    return new Verdict(
        result.type(),
        outcome,
        String.format(
            Locale.ROOT,
            "%s  %s  baseline %.1f s  current %.1f s  %+.1f %%",
            outcome,
            type,
            baseline / 1000,
            current / 1000,
            change));
  }

  /** A failed setup step: no verdict for any type. */
  public static Verdict setupError(String message) {
    return new Verdict(null, Outcome.ERROR, "ERROR  setup  " + message);
  }

  /** The type the verdict is about, or null for the setup. */
  public CompactionType type() {
    return type;
  }

  public Outcome outcome() {
    return outcome;
  }

  public String line() {
    return line;
  }

  /** 2 when any verdict is an error, 1 when any is a regression, else 0. */
  public static int exitCode(List<Verdict> verdicts) {
    if (verdicts.stream().anyMatch(v -> v.outcome == Outcome.ERROR)) {
      return 2;
    }
    if (verdicts.stream().anyMatch(v -> v.outcome == Outcome.FAIL)) {
      return 1;
    }
    return 0;
  }

  private static String name(CompactionType type) {
    return type.name().toLowerCase(Locale.ROOT);
  }
}

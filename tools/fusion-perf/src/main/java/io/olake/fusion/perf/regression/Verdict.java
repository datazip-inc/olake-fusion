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
  /**
   * Outcomes; exit code 0 for the first three, 1 for a regression, 2 for an error or an
   * inconclusive run.
   */
  public enum Outcome {
    PASS,
    IMPROVED,
    SEED,
    FAIL,
    INCONCLUSIVE,
    ERROR
  }

  /**
   * The machine's CPU benchmark score against the baseline's (CI's PERF_MACHINE_CLASS): normal
   * (within the tolerance), slow, fast, or unknown (no score on either side).
   */
  public enum Machine {
    NORMAL,
    SLOW,
    FAST,
    UNKNOWN
  }

  private final CompactionType type;
  private final Outcome outcome;
  private final String line;
  private final String reason;

  private Verdict(CompactionType type, Outcome outcome, String line) {
    this(type, outcome, line, null);
  }

  private Verdict(CompactionType type, Outcome outcome, String line, String reason) {
    this.type = type;
    this.outcome = outcome;
    this.line = line;
    this.reason = reason;
  }

  /**
   * Compares a measured run with the baseline median of its type: {@code FAIL} when slower than the
   * median times 1 + {@code margin}, {@code IMPROVED} when faster than the median times 1 - {@code
   * margin}, else {@code PASS}. On a machine the baseline's medians do not hold for, the verdict is
   * {@code INCONCLUSIVE}: a {@code FAIL} on a slow machine (which only adds time), and every
   * verdict on a fast machine or one with no CPU benchmark score (which could hide a regression). A
   * null machine (a local run) is not checked.
   */
  public static Verdict of(
      CompactionResult result, double baselineMs, double margin, Machine machine) {
    String type = name(result.type());
    Optional<String> error = result.errorReason();
    if (error.isPresent()) {
      return new Verdict(result.type(), Outcome.ERROR, "ERROR  " + type + "  " + error.get());
    }
    double current = result.durationMs();
    double change = (current - baselineMs) / baselineMs * 100;
    Outcome outcome;
    if (current > baselineMs * (1 + margin)) {
      outcome = Outcome.FAIL;
    } else if (current < baselineMs * (1 - margin)) {
      outcome = Outcome.IMPROVED;
    } else {
      outcome = Outcome.PASS;
    }
    String reason = null;
    if (machine == Machine.SLOW && outcome == Outcome.FAIL) {
      outcome = Outcome.INCONCLUSIVE;
      reason = "slow machine, rerun";
    } else if (machine == Machine.FAST || machine == Machine.UNKNOWN) {
      outcome = Outcome.INCONCLUSIVE;
      reason = machine == Machine.FAST ? "fast machine, rerun" : "no CPU score, rerun";
    }
    return new Verdict(
        result.type(),
        outcome,
        String.format(
            Locale.ROOT,
            "%s  %s  baseline %.1f s  current %.1f s  %+.1f %%%s",
            outcome,
            type,
            baselineMs / 1000,
            current / 1000,
            change,
            reason == null ? "" : "  " + reason),
        reason);
  }

  /** A seed run: measured for a new baseline, compared with nothing. */
  public static Verdict seed(CompactionResult result) {
    String type = name(result.type());
    Optional<String> error = result.errorReason();
    if (error.isPresent()) {
      return new Verdict(result.type(), Outcome.ERROR, "ERROR  " + type + "  " + error.get());
    }
    return new Verdict(
        result.type(),
        Outcome.SEED,
        String.format(Locale.ROOT, "SEED  %s  current %.1f s", type, result.durationMs() / 1000.0));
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

  /** Why the verdict is inconclusive, or null. */
  public String reason() {
    return reason;
  }

  /** 2 when any verdict is an error or inconclusive, 1 when any is a regression, else 0. */
  public static int exitCode(List<Verdict> verdicts) {
    if (verdicts.stream()
        .anyMatch(v -> v.outcome == Outcome.ERROR || v.outcome == Outcome.INCONCLUSIVE)) {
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

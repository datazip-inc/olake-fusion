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
import io.olake.fusion.perf.core.FusionCompaction;
import io.olake.fusion.perf.core.PerfEnv;
import io.olake.fusion.perf.core.PerfException;
import io.olake.fusion.perf.core.QueryEngine;
import io.olake.fusion.perf.core.RunTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The regression flow: register a table on the pre-built dataset's Sn, run the one configured
 * compaction type once from Sn and compare its duration with the baseline. With a query engine,
 * TPC-H Q1 is timed after the run, never at Sn (a reader of the uncompacted Sn needs more memory
 * than the stack has).
 */
public final class RegressionRun {
  private static final Logger LOG = LoggerFactory.getLogger(RegressionRun.class);

  private final PerfEnv env;
  private final RegressionSettings settings;

  public RegressionRun(PerfEnv env, RegressionSettings settings) {
    this.env = env;
    this.settings = settings;
  }

  /** The results of one run: the one type's. */
  public static final class Results {
    private final List<CompactionResult> types;
    private final String location;

    Results(List<CompactionResult> types, String location) {
      this.types = List.copyOf(types);
      this.location = location;
    }

    public List<CompactionResult> types() {
      return types;
    }

    /** Where the run wrote its files, or null when it wrote under the dataset's location. */
    public String location() {
      return location;
    }
  }

  /**
   * Registers this run's table on a checked dataset, runs the type once from Sn, then rolls the
   * table back to Sn. With {@code regression.runs-location}, the run writes its files under its own
   * location there (see {@link #deleteRunFiles}); the table is not dropped.
   *
   * @param runId names the run's table
   */
  public Results compactDataset(Dataset dataset, String runId) {
    TableIdentifier id =
        TableIdentifier.of(
            env.tableId().namespace(),
            env.tableId().name() + "_" + runId.replaceAll("[^A-Za-z0-9_]", "_"));
    Table table = RunTable.register(env.catalog(), id, dataset);
    String location =
        settings.runsLocation() == null
            ? null
            : settings.runsLocation()
                + runId
                + "-"
                + settings.type().name().toLowerCase(Locale.ROOT)
                + "/";
    try {
      if (location != null) {
        RunTable.writeTo(table, location);
      }
      return new Results(List.of(compact(table)), location);
    } finally {
      RunTable.rollBackToSn(table, dataset);
    }
  }

  private CompactionResult compact(Table table) {
    FusionCompaction fusion =
        new FusionCompaction(
            env.fusion(),
            env.fusionCatalog(),
            settings.targetSizeBytes(),
            settings.runTimeout(),
            env.executorPods(),
            env.driverPod(),
            env.memorySampler());
    CompactionType type = settings.type();
    try {
      return queried(table, type, fusion.compactOnce(table, type));
    } catch (PerfException e) {
      LOG.error("{}: {} failed: {}", table.name(), type, e.getMessage());
      return CompactionResult.failed(type, null, e.getMessage());
    }
  }

  /**
   * The result with Q1's latency on the run's commit; failed when Q1 fails. Only a run that
   * committed as expected is queried, and only with a query engine.
   */
  private CompactionResult queried(Table table, CompactionType type, CompactionResult result) {
    QueryEngine engine = env.queryEngine();
    if (engine == null || result.errorReason().isPresent()) {
      return result;
    }
    QueryEngine.Result after;
    try {
      after = engine.tpchQ1(table.name());
    } catch (PerfException e) {
      return result.asFailed(e.getMessage());
    }
    LOG.info("{}: Q1 after {} took {} ms", table.name(), type, after.millis());
    return result.withQueryMs(after.millis());
  }

  /**
   * One verdict per result against the baseline median of its type, on the given machine (null: not
   * checked).
   *
   * @throws PerfException when the baseline holds no run of a type
   */
  public List<Verdict> verdicts(
      List<CompactionResult> results, Baseline baseline, Verdict.Machine machine) {
    List<Verdict> verdicts = new ArrayList<>();
    for (CompactionResult result : results) {
      CompactionType type = result.type();
      double median =
          baseline
              .median(type)
              .orElseThrow(
                  () ->
                      new PerfException(
                          "the baseline holds no " + type + " run: run the workflow's seed"));
      verdicts.add(Verdict.of(result, median, settings.margin(), machine));
    }
    return verdicts;
  }

  /** One seed verdict per result. */
  public List<Verdict> seedVerdicts(List<CompactionResult> results) {
    List<Verdict> verdicts = new ArrayList<>();
    results.forEach(result -> verdicts.add(Verdict.seed(result)));
    return verdicts;
  }

  /**
   * The baseline with this run's results added; only for a run whose exit code is 0. {@code
   * cpuBench} and {@code machine} describe the machine, or are null.
   */
  public Baseline updatedBaseline(
      Baseline baseline,
      Results results,
      String commit,
      String date,
      Double cpuBench,
      String machine) {
    return baseline.withRun(
        results.types(), commit, date, settings.historySize(), cpuBench, machine);
  }

  /** Deletes the files the run wrote under its own location; nothing without one. */
  public void deleteRunFiles(Results results) {
    if (results.location() != null) {
      RunTable.deleteRunFiles(env.io(), results.location());
    }
  }
}

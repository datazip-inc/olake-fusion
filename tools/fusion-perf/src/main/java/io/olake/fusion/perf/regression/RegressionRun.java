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
import io.olake.fusion.perf.core.Snapshots;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * The regression flow: register a table on the pre-built dataset's Sn, run each compaction type
 * once from Sn and compare its duration with the baseline. With a query engine, TPC-H Q1 is timed
 * after each type, never at Sn (a reader of the uncompacted Sn needs more memory than the stack
 * has); every type must give the same Q1 result as the first type queried.
 */
public final class RegressionRun {
  private static final Logger LOG = LoggerFactory.getLogger(RegressionRun.class);

  private final PerfEnv env;
  private final RegressionSettings settings;

  public RegressionRun(PerfEnv env, RegressionSettings settings) {
    this.env = env;
    this.settings = settings;
  }

  /** The results of one run, one per type. */
  public static final class Results {
    private final List<CompactionResult> types;

    Results(List<CompactionResult> types) {
      this.types = List.copyOf(types);
    }

    public List<CompactionResult> types() {
      return types;
    }
  }

  /**
   * Registers this run's table on a checked dataset, runs each type once from Sn, then rolls the
   * table back to Sn. The table is not dropped and the run's files are not deleted.
   *
   * @param runId names the run's table
   */
  public Results compactDataset(Dataset dataset, String runId) {
    TableIdentifier id =
        TableIdentifier.of(
            env.tableId().namespace(),
            env.tableId().name() + "_" + runId.replaceAll("[^A-Za-z0-9_]", "_"));
    Table table = RunTable.register(env.catalog(), id, dataset);
    try {
      return new Results(compactFrom(table, dataset.snSnapshotId()));
    } finally {
      RunTable.rollBackToSn(table, dataset);
    }
  }

  private List<CompactionResult> compactFrom(Table table, long sn) {
    FusionCompaction fusion =
        new FusionCompaction(
            env.fusion(),
            env.fusionCatalog(),
            settings.targetSizeBytes(),
            settings.runTimeout(),
            env.executorPods(),
            env.driverPod(),
            env.memorySampler());
    List<CompactionResult> results = new ArrayList<>();
    // Q1's result after the first type queried; each later type must return the same.
    QueryEngine.Result[] reference = new QueryEngine.Result[1];
    for (CompactionType type : settings.types()) {
      try {
        if (!results.isEmpty()) {
          // A run past its timeout still runs in Fusion; rolling back and setting the next cron
          // before it ends would get the next type skipped and its commit on top of Sn.
          fusion.awaitIdle(table);
        }
        Snapshots.rollbackTo(table, sn);
        results.add(queried(table, type, fusion.compactOnce(table, type), reference));
      } catch (PerfException e) {
        // Keep the types already run; the types after this one are not run.
        LOG.error("{}: {} failed: {}", table.name(), type, e.getMessage());
        results.add(CompactionResult.failed(type, null, e.getMessage()));
        break;
      }
    }
    return results;
  }

  /**
   * The result with Q1's latency on the run's commit; failed when Q1 fails or its result differs
   * from {@code reference[0]}, Q1's result after the first type queried (set by that type). Only a
   * run that committed as expected is queried, and only with a query engine.
   */
  private CompactionResult queried(
      Table table, CompactionType type, CompactionResult result, QueryEngine.Result[] reference) {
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
    CompactionResult withQuery = result.withQueryMs(after.millis());
    if (reference[0] == null) {
      reference[0] = after;
    } else if (!after.rows().equals(reference[0].rows())) {
      LOG.error(
          "{}: Q1 after {} returned {}, after the first type {}",
          table.name(),
          type,
          after.rows(),
          reference[0].rows());
      return withQuery.asFailed(
          "Q1 result after the run differs from Q1 after the first type (see the log)");
    }
    return withQuery;
  }

  /** One verdict per result against the baseline (a type with no history: first run). */
  public List<Verdict> verdicts(List<CompactionResult> results, Baseline baseline) {
    List<Verdict> verdicts = new ArrayList<>();
    for (CompactionResult result : results) {
      verdicts.add(Verdict.of(result, baseline.median(result.type()), settings.margin()));
    }
    return verdicts;
  }

  /** The baseline with this run's results added; only for a run whose exit code is 0. */
  public Baseline updatedBaseline(Baseline baseline, Results results, String commit, String date) {
    return baseline.withRun(results.types(), commit, date, settings.historySize());
  }
}

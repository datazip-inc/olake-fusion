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
import io.olake.fusion.perf.core.RunTable;
import io.olake.fusion.perf.core.Snapshots;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * The regression flow: register a table on the pre-built dataset's Sn, run each compaction type
 * once from Sn and compare its duration with the baseline.
 */
public final class RegressionRun {
  private static final Logger LOG = LoggerFactory.getLogger(RegressionRun.class);

  private final PerfEnv env;
  private final RegressionSettings settings;

  public RegressionRun(PerfEnv env, RegressionSettings settings) {
    this.env = env;
    this.settings = settings;
  }

  /**
   * Registers this run's table on a checked dataset, runs each type once from Sn, then rolls the
   * table back to Sn. The table is not dropped and the run's files are not deleted.
   *
   * @param runId names the run's table
   */
  public List<CompactionResult> compactDataset(Dataset dataset, String runId) {
    TableIdentifier id =
        TableIdentifier.of(
            env.tableId().namespace(),
            env.tableId().name() + "_" + runId.replaceAll("[^A-Za-z0-9_]", "_"));
    Table table = RunTable.register(env.catalog(), id, dataset);
    try {
      return compactFrom(table, dataset.snSnapshotId());
    } finally {
      RunTable.rollBackToSn(table, dataset);
    }
  }

  private List<CompactionResult> compactFrom(Table table, long sn) {
    FusionCompaction fusion =
        new FusionCompaction(
            env.fusion(), env.fusionCatalog(), settings.targetSizeBytes(), settings.runTimeout());
    List<CompactionResult> results = new ArrayList<>();
    for (CompactionType type : settings.types()) {
      try {
        Snapshots.rollbackTo(table, sn);
        results.add(fusion.compactOnce(table, type));
      } catch (PerfException e) {
        // Keep the types already run; the types after this one are not run.
        LOG.error("{}: {} failed: {}", table.name(), type, e.getMessage());
        results.add(CompactionResult.failed(type, null, e.getMessage()));
        break;
      }
    }
    return results;
  }

  /** One verdict per result against the baseline (a type with no history: first run). */
  public List<Verdict> verdicts(List<CompactionResult> results, Baseline baseline) {
    List<Verdict> verdicts = new ArrayList<>();
    for (CompactionResult result : results) {
      verdicts.add(Verdict.of(result, baseline.median(result.type()), settings.margin()));
    }
    return verdicts;
  }

  /** The baseline with this run's durations added; only for a run whose exit code is 0. */
  public Baseline updatedBaseline(
      Baseline baseline, List<CompactionResult> results, String commit, String date) {
    Map<CompactionType, Long> durations = new EnumMap<>(CompactionType.class);
    results.forEach(result -> durations.put(result.type(), result.durationMs()));
    return baseline.withRun(durations, commit, date, settings.historySize());
  }
}

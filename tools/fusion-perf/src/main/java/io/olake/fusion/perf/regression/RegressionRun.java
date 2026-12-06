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

import io.olake.fusion.perf.core.CompactionEngine;
import io.olake.fusion.perf.core.CompactionResult;
import io.olake.fusion.perf.core.CompactionType;
import io.olake.fusion.perf.core.FusionCompaction;
import io.olake.fusion.perf.core.Ingestion;
import io.olake.fusion.perf.core.InputSets;
import io.olake.fusion.perf.core.PerfEnv;
import io.olake.fusion.perf.core.PerfException;
import io.olake.fusion.perf.core.S0Loader;
import io.olake.fusion.perf.core.Snapshots;
import io.olake.fusion.perf.core.TableSetup;
import org.apache.iceberg.Files;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The regression flow: build the workload at Sn once, then run each compaction type once from Sn
 * and compare its duration with the baseline.
 */
public final class RegressionRun {
  private static final Logger LOG = LoggerFactory.getLogger(RegressionRun.class);

  /**
   * Fusion's dangling delete cleaning commits its own snapshots; off on the test table so the only
   * commits after Sn are the measured run's.
   */
  private static final Map<String, String> TABLE_PROPERTIES =
      Map.of("clean-dangling-delete-files.enabled", "false");

  private final PerfEnv env;
  private final RegressionSettings settings;

  public RegressionRun(PerfEnv env, RegressionSettings settings) {
    this.env = env;
    this.settings = settings;
  }

  /**
   * Creates the table, loads S0 and applies sets 1..n; resumes after the last applied set.
   *
   * @param inputs the directory {@code scripts/prepare_inputs.py} wrote
   * @return the Sn snapshot id
   */
  public long prepare(Path inputs) {
    Table table = TableSetup.createIfMissing(env.catalog(), env.tableId(), TABLE_PROPERTIES);
    S0Loader.load(table, Files.localInput(inputs.resolve("lineitem.tbl").toFile()));
    long sn = Ingestion.applyUpTo(table, InputSets.localDirectory(inputs), settings.sets());
    LOG.info("{}: Sn (set {}) is snapshot {}", table.name(), settings.sets(), sn);
    return sn;
  }

  /** Runs each type once from Sn, in the order Minor, Major, Full. */
  public List<CompactionResult> compactEachType() {
    Table table = env.table().orElseThrow(() -> new PerfException("Sn missing; run --prepare"));
    long sn =
        Snapshots.ofSet(table, settings.sets())
            .map(Snapshot::snapshotId)
            .orElseThrow(() -> new PerfException("Sn missing; run --prepare"));
    CompactionEngine fusion =
        new FusionCompaction(
            env.fusion(), env.fusionCatalog(), settings.targetSizeBytes(), settings.runTimeout());
    List<CompactionResult> results = new ArrayList<>();
    for (CompactionType type : settings.types()) {
      Snapshots.rollbackTo(table, sn);
      results.add(fusion.compactOnce(table, type));
    }
    return results;
  }

  /** One verdict per result against the baseline (none, or another fingerprint: first runs). */
  public List<Verdict> verdicts(
      List<CompactionResult> results, Baseline baseline, Map<String, String> fingerprint) {
    boolean comparable = baseline.matches(fingerprint);
    List<Verdict> verdicts = new ArrayList<>();
    for (CompactionResult result : results) {
      verdicts.add(
          Verdict.of(
              result,
              comparable ? baseline.median(result.type()) : Optional.empty(),
              settings.margin()));
    }
    return verdicts;
  }

  /** The baseline with this run's durations added; only for a run whose exit code is 0. */
  public Baseline updatedBaseline(
      Baseline baseline,
      List<CompactionResult> results,
      Map<String, String> fingerprint,
      String commit,
      String date) {
    Map<CompactionType, Long> durations = new EnumMap<>(CompactionType.class);
    results.forEach(result -> durations.put(result.type(), result.durationMs()));
    return baseline.withRun(fingerprint, durations, commit, date, settings.historySize());
  }
}

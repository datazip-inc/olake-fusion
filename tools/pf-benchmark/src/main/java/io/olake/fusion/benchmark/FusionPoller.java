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

package io.olake.fusion.benchmark;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Adds finished Fusion Runs to compactions-fusion.csv with the resources they used, read from the
 * optimizer's live Spark REST API (R12). Runs on the Fusion-arm query pod at each firing.
 */
final class FusionPoller {
  private static final Logger LOG = LoggerFactory.getLogger(FusionPoller.class);

  private final BenchmarkEnv env;
  private final FusionApi fusion;
  private final String catalog;
  private final String optimizerUi;

  FusionPoller(BenchmarkEnv env) {
    this.env = env;
    this.fusion = FusionApi.fromEnv(env.config());
    this.catalog = env.config().require("fusion.catalog");
    this.optimizerUi = env.config().require("fusion.optimizer-ui-url");
  }

  /** Records Runs not yet in the file; a Run is known by its start and end time. */
  void poll() {
    ResultsFile file = env.compactions(Arm.FUSION);
    Set<String> known = new HashSet<>();
    for (CompactionRow row : CsvRows.compactions(file.lines())) {
      known.add(row.startTime() + "/" + row.endTime());
    }
    List<FusionRunRows.FusionRun> runs =
        FusionRunRows.runs(fusion.optimizingProcesses(catalog, env.tableId()));
    String stages = optimizerStages();
    // oldest first, so the file stays in time order
    for (int i = runs.size() - 1; i >= 0; i--) {
      FusionRunRows.FusionRun run = runs.get(i);
      CompactionRow row = run.row();
      if (known.contains(row.startTime() + "/" + row.endTime())) {
        continue;
      }
      Usage usage = usage(stages, run.runId());
      file.append(
          CsvRows.compaction(
              new CompactionRow(
                  row.arm(),
                  row.startTime(),
                  row.endTime(),
                  row.status(),
                  usage == null ? null : usage.executorsUsed(),
                  usage == null ? null : usage.memoryUsed(),
                  usage == null ? null : usage.coresUsed())));
    }
  }

  /** The optimizer's stages, or null when its UI cannot be read (rows then have no usage). */
  private String optimizerStages() {
    try {
      return SparkRest.stages(optimizerUi, SparkRest.firstAppId(optimizerUi));
    } catch (BenchmarkException e) {
      LOG.warn("Fusion optimizer usage metrics unavailable: {}", e.getMessage());
      return null;
    }
  }

  private static Usage usage(String stages, long runId) {
    if (stages == null) {
      return null;
    }
    Usage usage =
        SparkUsage.fromStages(
            stages,
            description -> {
              OptionalLong id = FusionJobMatcher.runId(description);
              return id.isPresent() && id.getAsLong() == runId;
            });
    // no stage left in the optimizer's UI for this Run (spark.ui.retainedStages exceeded)
    return usage.executorsUsed() == 0 ? null : usage;
  }
}

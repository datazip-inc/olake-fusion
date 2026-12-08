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

import io.olake.fusion.perf.core.CompactionType;
import io.olake.fusion.perf.core.Dataset;
import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.Workload;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** The {@code regression.*} settings, checked when the run starts. */
public final class RegressionSettings {
  private final double margin;
  private final int historySize;
  private final Duration runTimeout;
  private final List<CompactionType> types;
  private final long targetSizeBytes;
  private final Optional<String> dataset;
  private final String datasetRoot;
  private final String runsRoot;

  private RegressionSettings(PerfConfig config) {
    this.margin = config.requirePositiveDouble("regression.margin");
    this.historySize = (int) config.requireLong("regression.history-size", 1);
    this.runTimeout = config.requireDuration("regression.run-timeout");
    // Fusion plans a type on an unchanged snapshot only when it is higher than the last one
    // (TableRuntimeRefreshExecutor.isNecessary), so the types always run Minor, Major, Full.
    this.types =
        Arrays.stream(config.require("regression.types").split(","))
            .map(CompactionType::parse)
            .distinct()
            .sorted()
            .collect(Collectors.toUnmodifiableList());
    this.targetSizeBytes = config.requireLong("fusion.target-size-bytes", 1);
    this.dataset = Optional.ofNullable(config.get("regression.dataset", null));
    this.datasetRoot = dataset.isPresent() ? config.require("regression.dataset-root") : null;
    this.runsRoot = dataset.isPresent() ? config.require("regression.runs-root") : null;
  }

  /** Fails naming the first missing or invalid key. */
  public static RegressionSettings from(PerfConfig config) {
    return new RegressionSettings(config);
  }

  public double margin() {
    return margin;
  }

  public int historySize() {
    return historySize;
  }

  public Duration runTimeout() {
    return runTimeout;
  }

  public List<CompactionType> types() {
    return types;
  }

  public long targetSizeBytes() {
    return targetSizeBytes;
  }

  /** The id of the pre-built dataset to run on; empty: the table {@code --prepare} builds. */
  public Optional<String> dataset() {
    return dataset;
  }

  /** The dataset's directory; only when {@link #dataset()} is set. */
  public String datasetLocation() {
    return Dataset.location(datasetRoot, dataset.orElseThrow());
  }

  /** The run's directory for its own files, ending in "/"; only when {@link #dataset()} is set. */
  public String runPrefix(String runId) {
    return Dataset.location(runsRoot, runId);
  }

  /**
   * What makes durations comparable: the workload, the dataset when there is one, and the
   * environment the workflow describes in {@code PERF_ENVIRONMENT} (runner, stack config, optimizer
   * parallelism).
   */
  public static Map<String, String> fingerprint(
      Workload workload, Optional<String> dataset, String environment) {
    Map<String, String> fingerprint = new LinkedHashMap<>(workload.fingerprint());
    dataset.ifPresent(id -> fingerprint.put("dataset", id));
    fingerprint.put("environment", environment);
    return fingerprint;
  }
}

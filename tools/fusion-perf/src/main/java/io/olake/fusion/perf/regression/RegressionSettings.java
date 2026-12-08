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

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/** The {@code regression.*} settings, checked when the run starts. */
public final class RegressionSettings {
  private final double margin;
  private final int historySize;
  private final Duration runTimeout;
  private final List<CompactionType> types;
  private final long targetSizeBytes;
  private final String dataset;
  private final String datasetRoot;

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
    this.dataset = config.require("regression.dataset");
    this.datasetRoot = config.require("regression.dataset-root");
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

  /** The id of the pre-built dataset to run on. */
  public String dataset() {
    return dataset;
  }

  /** The dataset's directory. */
  public String datasetLocation() {
    return Dataset.location(datasetRoot, dataset);
  }
}

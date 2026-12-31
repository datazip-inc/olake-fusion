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

/** The {@code regression.*} settings, checked when the run starts. */
public final class RegressionSettings {
  private final double margin;
  private final int historySize;
  private final Duration runTimeout;
  private final CompactionType type;
  private final long targetSizeBytes;
  private final Dataset dataset;
  private final String runsLocation;

  private RegressionSettings(PerfConfig config) {
    this.margin = config.requirePositiveDouble("regression.margin");
    this.historySize = (int) config.requireLong("regression.history-size", 1);
    this.runTimeout = config.requireDuration("regression.run-timeout");
    this.type = CompactionType.parse(config.require("regression.type"));
    this.targetSizeBytes = config.requireLong("fusion.target-size-bytes", 1);
    this.dataset =
        new Dataset(
            config.require("regression.dataset-metadata"),
            config.requireLong("regression.dataset-snapshot-id", 0));
    String runs = config.get("regression.runs-location", null);
    this.runsLocation = runs == null || runs.endsWith("/") ? runs : runs + "/";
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

  /** The one type this run measures. */
  public CompactionType type() {
    return type;
  }

  public long targetSizeBytes() {
    return targetSizeBytes;
  }

  /** The pre-built dataset to run on: its Sn metadata file and Sn snapshot id. */
  public Dataset dataset() {
    return dataset;
  }

  /**
   * Where each run writes its data and metadata files ({@code <location><run id>-<type>/}), ending
   * in "/"; null to write under the dataset's location.
   */
  public String runsLocation() {
    return runsLocation;
  }
}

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
import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.PerfException;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** The {@code regression.*} settings, checked when the run starts. */
public final class RegressionSettings {
  private final double scaleFactor;
  private final int sets;
  private final double cdcMix;
  private final double margin;
  private final int historySize;
  private final Duration runTimeout;
  private final List<CompactionType> types;
  private final long targetSizeBytes;

  private RegressionSettings(PerfConfig config) {
    this.scaleFactor = config.requirePositiveDouble("regression.sf");
    this.sets = (int) config.requireLong("regression.sets", 1);
    this.cdcMix = share(config, "regression.cdc-mix");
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
  }

  /** Fails naming the first missing or invalid key. */
  public static RegressionSettings from(PerfConfig config) {
    return new RegressionSettings(config);
  }

  public int sets() {
    return sets;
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

  /**
   * What makes durations comparable: the workload settings and the environment the workflow
   * describes in {@code PERF_ENVIRONMENT} (runner image, stack config, optimizer parallelism).
   */
  public Map<String, String> fingerprint(String environment) {
    Map<String, String> fingerprint = new LinkedHashMap<>();
    fingerprint.put("regression.sf", String.valueOf(scaleFactor));
    fingerprint.put("regression.sets", String.valueOf(sets));
    fingerprint.put("regression.cdc-mix", String.valueOf(cdcMix));
    fingerprint.put("environment", environment);
    return fingerprint;
  }

  private static double share(PerfConfig config, String key) {
    String value = config.require(key);
    try {
      double number = Double.parseDouble(value);
      if (number >= 0 && number <= 1) {
        return number;
      }
    } catch (NumberFormatException e) {
      // reported below with the key
    }
    throw new PerfException("Invalid value for " + key + ": '" + value + "' (a share from 0 to 1)");
  }
}

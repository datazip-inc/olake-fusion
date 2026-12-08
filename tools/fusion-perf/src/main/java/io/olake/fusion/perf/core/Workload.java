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

package io.olake.fusion.perf.core;

import java.util.LinkedHashMap;
import java.util.Map;

/** The TPC-H workload a table holds: scale factor, number of CDC sets and their insert share. */
public final class Workload {
  private final double scaleFactor;
  private final int sets;
  private final double cdcMix;

  public Workload(double scaleFactor, int sets, double cdcMix) {
    this.scaleFactor = scaleFactor;
    this.sets = sets;
    this.cdcMix = cdcMix;
  }

  /**
   * Reads {@code <prefix>.sf}, {@code <prefix>.sets} and {@code <prefix>.cdc-mix}; fails naming the
   * first missing or invalid key.
   */
  public static Workload from(PerfConfig config, String prefix) {
    return new Workload(
        config.requirePositiveDouble(prefix + ".sf"),
        (int) config.requireLong(prefix + ".sets", 1),
        share(config, prefix + ".cdc-mix"));
  }

  public double scaleFactor() {
    return scaleFactor;
  }

  public int sets() {
    return sets;
  }

  public double cdcMix() {
    return cdcMix;
  }

  /** The workload's part of a baseline fingerprint. */
  public Map<String, String> fingerprint() {
    Map<String, String> fingerprint = new LinkedHashMap<>();
    fingerprint.put("sf", String.valueOf(scaleFactor));
    fingerprint.put("sets", String.valueOf(sets));
    fingerprint.put("cdc-mix", String.valueOf(cdcMix));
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

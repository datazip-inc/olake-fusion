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

import org.apache.iceberg.Table;

/** Sets the Fusion-arm optimizing properties once (R8, D-4). */
public final class FusionArmConfigurer {
  // Fusion table properties (fusion-core TableProperties); copied so the benchmark does not depend
  // on the Fusion server classpath.
  static final String ENABLED = "self-optimizing.enabled";
  static final String MINOR_CRON = "self-optimizing.minor.trigger.cron";
  static final String MAJOR_CRON = "self-optimizing.major.trigger.cron";
  static final String FULL_CRON = "self-optimizing.full.trigger.cron";
  static final String TARGET_SIZE = "self-optimizing.target-size";
  static final String QUOTA = "self-optimizing.quota";

  /** The single Fusion-arm table may use the whole optimizer (design section 3). */
  private static final String FULL_QUOTA = "1.0";

  private FusionArmConfigurer() {}

  public static void configure(Table table, FusionArmSettings settings) {
    table
        .updateProperties()
        .set(ENABLED, "true")
        .set(MINOR_CRON, orEmpty(settings.minorCron()))
        .set(MAJOR_CRON, orEmpty(settings.majorCron()))
        .set(FULL_CRON, orEmpty(settings.fullCron()))
        .set(TARGET_SIZE, String.valueOf(settings.targetSizeBytes()))
        .set(QUOTA, FULL_QUOTA)
        .commit();
  }

  /** Fusion treats an empty cron as "never" (CronUtils in fusion-core). */
  private static String orEmpty(String cron) {
    return cron == null ? "" : cron;
  }
}

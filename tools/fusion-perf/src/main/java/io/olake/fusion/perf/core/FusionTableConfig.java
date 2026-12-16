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

import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateProperties;

/**
 * Sets and clears Fusion's optimizing table properties. The keys are copied from fusion-core
 * TableProperties so the tools do not depend on the Fusion server classpath.
 */
public final class FusionTableConfig {
  static final String ENABLED = "self-optimizing.enabled";
  static final String TARGET_SIZE = "self-optimizing.target-size";
  static final String QUOTA = "self-optimizing.quota";

  /** The single test table may use the whole optimizer. */
  private static final String FULL_QUOTA = "1.0";

  private FusionTableConfig() {}

  /**
   * Enables optimization with {@code cron} for {@code type} and empty crons (Never) for the rest.
   */
  public static void scheduleOnly(Table table, CompactionType type, String cron, long targetSize) {
    UpdateProperties update =
        table
            .updateProperties()
            .set(ENABLED, "true")
            .set(QUOTA, FULL_QUOTA)
            .set(TARGET_SIZE, String.valueOf(targetSize));
    for (CompactionType each : CompactionType.values()) {
      update.set(each.cronProperty(), each == type ? cron : "");
    }
    update.commit();
  }

  /** Sets every compaction cron to empty (Never); optimization stays enabled. */
  public static void clearCrons(Table table) {
    UpdateProperties update = table.updateProperties();
    for (CompactionType each : CompactionType.values()) {
      update.set(each.cronProperty(), "");
    }
    update.commit();
  }
}

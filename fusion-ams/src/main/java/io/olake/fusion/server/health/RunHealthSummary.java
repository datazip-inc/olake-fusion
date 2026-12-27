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

package io.olake.fusion.server.health;

import io.olake.fusion.table.TableHealth;
import io.olake.fusion.table.descriptor.RunHealthInfo;
import io.olake.fusion.utils.JacksonUtil;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Health before and after each compaction run, kept as keys of the run's summary in {@code
 * table_process}:
 *
 * <ul>
 *   <li>{@value #HEALTH_BEFORE}: copied from the stored health when the run is planned;
 *   <li>{@value #COMMITTED_SNAPSHOT}: the snapshot the run committed;
 *   <li>{@value #HEALTH_AFTER}: written by {@link RunHealthStore} when the health job checks that
 *       snapshot.
 * </ul>
 *
 * <p>This class only reads and writes those keys; it does not touch the database.
 */
public final class RunHealthSummary {

  public static final String HEALTH_BEFORE = "health-before";
  public static final String HEALTH_AFTER = "health-after";
  public static final String COMMITTED_SNAPSHOT = "committed-snapshot-id";
  private static final List<String> KEYS = List.of(HEALTH_BEFORE, HEALTH_AFTER, COMMITTED_SNAPSHOT);

  private RunHealthSummary() {}

  /** The table's health as a run summary value; null when it has not been checked yet. */
  public static String encode(TableHealth health) {
    return health == null
        ? null
        : JacksonUtil.toJSONString(
            new RunHealthInfo(
                health.getScore(),
                String.valueOf(health.getSnapshotId()),
                health.getCounts().getDataFiles(),
                health.getCounts().mergeableSmallFiles(),
                health.getCounts().getDataSize(),
                health.getCounts().getEqualityDeleteFiles(),
                health.getCounts().getPositionDeleteFiles(),
                health.getCounts().getRecords()));
  }

  /** Health before the run, from its summary; null when not known. */
  public static RunHealthInfo before(Map<String, String> summary) {
    return decode(summary, HEALTH_BEFORE);
  }

  /** Health after the run, from its summary; null when not known. */
  public static RunHealthInfo after(Map<String, String> summary) {
    return decode(summary, HEALTH_AFTER);
  }

  /** The snapshot the run committed, from its summary; null when it committed nothing. */
  public static String committedSnapshot(Map<String, String> summary) {
    return summary == null ? null : summary.get(COMMITTED_SNAPSHOT);
  }

  private static RunHealthInfo decode(Map<String, String> summary, String key) {
    String value = summary == null ? null : summary.get(key);
    return value == null ? null : JacksonUtil.parseObject(value, RunHealthInfo.class);
  }

  /** The health keys of a stored summary, to carry over when the summary is written again. */
  public static Map<String, String> healthKeys(Map<String, String> summary) {
    Map<String, String> keys = new HashMap<>(summary == null ? Map.of() : summary);
    keys.keySet().retainAll(KEYS);
    return keys;
  }

  /** The summary without the health keys, which the APIs return as before and after. */
  public static Map<String, String> withoutHealthKeys(Map<String, String> summary) {
    if (summary == null) {
      return null;
    }
    Map<String, String> result = new HashMap<>(summary);
    result.keySet().removeAll(KEYS);
    return result;
  }
}

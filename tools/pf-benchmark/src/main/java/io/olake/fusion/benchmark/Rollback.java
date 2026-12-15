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

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** --rollback: both arms back to S0 (R11). */
public final class Rollback {
  private static final Logger LOG = LoggerFactory.getLogger(Rollback.class);

  private Rollback() {}

  public static void toS0(Table sparkArm, Table fusionArm) {
    StopTables.disableFusion(fusionArm);
    rollBack(sparkArm);
    rollBack(fusionArm);
  }

  private static void rollBack(Table table) {
    table.refresh();
    Long s0 = null;
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      if (snapshot.summary().containsKey(SnapshotKeys.S0_ROW_COUNT)) {
        s0 = snapshot.snapshotId();
      }
    }
    if (s0 == null) {
      throw new BenchmarkException(table.name() + ": S0 missing; nothing to roll back to");
    }
    table.manageSnapshots().rollbackTo(s0).commit();
    LOG.info("{}: rolled back to S0 snapshot {}", table.name(), s0);
  }
}

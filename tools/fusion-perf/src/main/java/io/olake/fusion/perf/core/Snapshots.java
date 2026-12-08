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

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** Snapshot lookups and the rollback the perf tools need. */
public final class Snapshots {
  private static final Logger LOG = LoggerFactory.getLogger(Snapshots.class);

  private Snapshots() {}

  /** The newest applied CDC set number among the current ancestors; 0 when there is none. */
  public static int lastAppliedSet(Table table) {
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      String setNumber = snapshot.summary().get(SnapshotKeys.SET_NUMBER);
      if (setNumber != null) {
        return Integer.parseInt(setNumber);
      }
    }
    return 0;
  }

  /** The current ancestor that applied CDC set {@code setNumber}, if any. */
  public static Optional<Snapshot> ofSet(Table table, int setNumber) {
    String wanted = String.valueOf(setNumber);
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      if (wanted.equals(snapshot.summary().get(SnapshotKeys.SET_NUMBER))) {
        return Optional.of(snapshot);
      }
    }
    return Optional.empty();
  }

  /** The current ancestor that loaded S0 ({@link S0Loader}), if any. */
  public static Optional<Snapshot> s0(Table table) {
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      if (snapshot.summary().containsKey(SnapshotKeys.S0_ROW_COUNT)) {
        return Optional.of(snapshot);
      }
    }
    return Optional.empty();
  }

  /** Makes {@code snapshotId} the current snapshot again; a no-op when it is current already. */
  public static void rollbackTo(Table table, long snapshotId) {
    table.refresh();
    if (table.currentSnapshot() != null && table.currentSnapshot().snapshotId() == snapshotId) {
      return;
    }
    table.manageSnapshots().rollbackTo(snapshotId).commit();
    LOG.info("{}: rolled back to snapshot {}", table.name(), snapshotId);
  }

  /**
   * The snapshots committed on top of {@code baseId}, oldest first.
   *
   * @throws PerfException when {@code baseId} is not an ancestor of the current snapshot
   */
  public static List<Snapshot> after(Table table, long baseId) {
    table.refresh();
    List<Snapshot> newer = new ArrayList<>();
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      if (snapshot.snapshotId() == baseId) {
        Collections.reverse(newer);
        return newer;
      }
      newer.add(snapshot);
    }
    throw new PerfException(
        table.name() + ": snapshot " + baseId + " is no longer an ancestor of the current one");
  }
}

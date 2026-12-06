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

/** Applies prepared CDC sets in order, resuming from the table's own state. */
public final class Ingestion {
  private Ingestion() {}

  /**
   * Applies every set after the last applied one up to {@code lastSet}; a set is never applied
   * twice, because the set number is read from the snapshot summary written in the same commit.
   *
   * @return the snapshot id of set {@code lastSet}
   */
  public static long applyUpTo(Table table, InputSets sets, int lastSet) {
    table.refresh();
    for (int next = Snapshots.lastAppliedSet(table) + 1; next <= lastSet; next++) {
      int setNumber = next;
      CdcSet set =
          sets.set(setNumber)
              .orElseThrow(() -> new PerfException("CDC set " + setNumber + " is not prepared"));
      CdcSetApplier.apply(table, setNumber, set);
    }
    return Snapshots.ofSet(table, lastSet)
        .orElseThrow(
            () ->
                new PerfException(
                    table.name() + ": set " + lastSet + " is not in the table's history"))
        .snapshotId();
  }
}

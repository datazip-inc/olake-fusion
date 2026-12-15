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

/** Reads the last applied set number from the table (D-3, R5). */
public final class LastAppliedSet {
  private LastAppliedSet() {}

  /** The set number of the newest ancestor snapshot with the set key; 0 when there is none. */
  public static int read(Table table) {
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      String setNumber = snapshot.summary().get(SnapshotKeys.SET_NUMBER);
      if (setNumber != null) {
        return Integer.parseInt(setNumber);
      }
    }
    return 0;
  }
}

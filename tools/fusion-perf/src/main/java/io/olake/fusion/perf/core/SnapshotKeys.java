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

/** Snapshot summary keys the perf tools write. */
public final class SnapshotKeys {
  /** Set number of the CDC set an ingestion snapshot applied. */
  public static final String SET_NUMBER = "perf.set-number";

  /** Row count of S0, on the S0 snapshot only. */
  public static final String S0_ROW_COUNT = "perf.s0.row-count";

  /** Summary key and value Fusion sets on its compaction commits (fusion-core SnapshotSummary). */
  public static final String PRODUCER = "snapshot.producer";

  public static final String FUSION_PRODUCER = "OPTIMIZE";

  private SnapshotKeys() {}
}

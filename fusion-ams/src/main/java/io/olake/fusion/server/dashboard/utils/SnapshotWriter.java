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

package io.olake.fusion.server.dashboard.utils;

import io.olake.fusion.api.CommitMetaProducer;

/** Who wrote a snapshot: the {@code producer} of the health history and the snapshots list. */
public enum SnapshotWriter {
  /** Fusion: compaction, removing delete files that no longer apply, or expiring old data. */
  FUSION,
  /** Any other commit on a table OLake writes to (it has the {@code olake_2pc} property). */
  OLAKE_GO,
  /** Any other commit on any other table. */
  EXTERNAL;

  /**
   * Only Fusion stamps its commits, so a commit by another engine on a table OLake writes to counts
   * as OLAKE_GO.
   *
   * @param stamp the snapshot's {@code snapshot.producer}; null or INGESTION when Fusion did not
   *     write it
   * @param olakeCreated whether the table has the {@code olake_2pc} property
   */
  public static SnapshotWriter of(String stamp, boolean olakeCreated) {
    if (CommitMetaProducer.OPTIMIZE.name().equals(stamp)
        || CommitMetaProducer.CLEAN_DANGLING_DELETE.name().equals(stamp)
        || CommitMetaProducer.DATA_EXPIRATION.name().equals(stamp)) {
      return FUSION;
    }
    return olakeCreated ? OLAKE_GO : EXTERNAL;
  }
}

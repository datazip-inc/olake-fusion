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

import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.table.TableHealth;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes health-after to the run that committed a snapshot, once the health job has checked it. The
 * keys and their format are {@link RunHealthSummary}'s.
 */
public class RunHealthStore extends PersistentBase {

  // a run's commit is normally checked within a minute, so only the latest runs can be waiting
  private static final int RUNS_TO_SCAN = 10;

  private static final RunHealthStore INSTANCE = new RunHealthStore();

  public static RunHealthStore getInstance() {
    return INSTANCE;
  }

  /** Writes health-after to the runs that committed the snapshot this health was checked on. */
  public void recordAfter(long tableId, TableHealth health) {
    String after = RunHealthSummary.encode(health);
    if (after == null) {
      return;
    }
    String snapshotId = String.valueOf(health.getSnapshotId());
    List<TableProcessMeta> runs =
        getAs(
            TableProcessMapper.class,
            mapper -> mapper.selectLatestProcesses(tableId, ProcessStatus.SUCCESS, RUNS_TO_SCAN));
    for (TableProcessMeta run : runs) {
      Map<String, String> summary = run.getSummary();
      if (summary == null
          || summary.containsKey(RunHealthSummary.HEALTH_AFTER)
          || !snapshotId.equals(summary.get(RunHealthSummary.COMMITTED_SNAPSHOT))) {
        continue;
      }
      Map<String, String> updated = new HashMap<>(summary);
      updated.put(RunHealthSummary.HEALTH_AFTER, after);
      doAs(
          TableProcessMapper.class,
          mapper -> mapper.updateProcessSummary(run.getProcessId(), updated));
    }
  }
}

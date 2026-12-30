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

package io.olake.fusion.server.scheduler.inline;

import io.olake.fusion.TableRuntime;
import io.olake.fusion.server.health.HealthStore;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.OptimizingProcessMapper;
import io.olake.fusion.server.persistence.mapper.SnapshotExpiryProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.scheduler.PeriodicTableScheduler;
import io.olake.fusion.server.table.TableService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OptimizingExpiringExecutor extends PeriodicTableScheduler {
  private static final Logger LOG = LoggerFactory.getLogger(OptimizingExpiringExecutor.class);

  private final Persistency persistency = new Persistency();
  /**
   * Each table keeps its newest 10,080 (one a minute for 7 days) runs with their tasks, expiry runs
   * and health history rows. Runs have no time limit, so history is not lost on upgrade; history
   * rows also go after 7 days ({@link HealthStore#KEEP_MS}).
   */
  public static final int KEEP_PER_TABLE = 7 * 24 * 60;

  private final long interval;
  private final int keepRuns;
  private final HealthStore healthStore;

  public OptimizingExpiringExecutor(
      TableService tableService, int intervalHours, HealthStore healthStore) {
    this(tableService, intervalHours, KEEP_PER_TABLE, healthStore);
  }

  OptimizingExpiringExecutor(
      TableService tableService, int intervalHours, int keepRuns, HealthStore healthStore) {
    super(tableService, 1);
    this.interval = intervalHours * 60 * 60 * 1000L;
    this.keepRuns = keepRuns;
    this.healthStore = healthStore;
  }

  @Override
  protected long getNextExecutingTime(TableRuntime tableRuntime) {
    return interval;
  }

  @Override
  protected boolean enabled(TableRuntime tableRuntime) {
    return true;
  }

  @Override
  protected long getExecutorDelay() {
    return 0;
  }

  @Override
  protected void execute(TableRuntime tableRuntime) {
    try {
      persistency.doExpiring(tableRuntime);
    } catch (Throwable throwable) {
      LOG.error(
          "Expiring table runtimes of {} failed.", tableRuntime.getTableIdentifier(), throwable);
    }
    try {
      // for all tables, at most once an hour
      healthStore.cleanUp(KEEP_PER_TABLE);
    } catch (Throwable throwable) {
      LOG.error("Cleaning up health history failed.", throwable);
    }
  }

  private class Persistency extends PersistentBase {
    public void doExpiring(TableRuntime tableRuntime) {
      long tableId = tableRuntime.getTableIdentifier().getId();
      // the newest run to remove; every older one goes too
      Long lastRun =
          getAs(
              TableProcessMapper.class, mapper -> mapper.selectNewestOverLimit(tableId, keepRuns));
      if (lastRun != null) {
        doAsTransaction(
            () -> doAs(TableProcessMapper.class, mapper -> mapper.deleteBefore(tableId, lastRun)),
            () ->
                doAs(
                    OptimizingProcessMapper.class,
                    mapper -> mapper.deleteProcessStateBefore(tableId, lastRun)),
            // these two delete below the id they are given
            () ->
                doAs(
                    OptimizingProcessMapper.class,
                    mapper -> mapper.deleteTaskRuntimesBefore(tableId, lastRun + 1)),
            () ->
                doAs(
                    OptimizingProcessMapper.class,
                    mapper -> mapper.deleteOptimizingQuotaBefore(tableId, lastRun + 1)));
      }
      Long lastExpiryRun =
          getAs(
              SnapshotExpiryProcessMapper.class,
              mapper -> mapper.selectNewestOverLimit(tableId, keepRuns));
      if (lastExpiryRun != null) {
        doAs(
            SnapshotExpiryProcessMapper.class,
            mapper -> mapper.deleteBefore(tableId, lastExpiryRun));
      }
    }
  }
}

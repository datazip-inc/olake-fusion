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
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.OptimizingProcessMapper;
import io.olake.fusion.server.persistence.mapper.SnapshotExpiryProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.scheduler.PeriodicTableScheduler;
import io.olake.fusion.server.table.TableService;
import io.olake.fusion.server.utils.SnowflakeIdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OptimizingExpiringExecutor extends PeriodicTableScheduler {
  private static final Logger LOG = LoggerFactory.getLogger(OptimizingExpiringExecutor.class);

  private final Persistency persistency = new Persistency();
  /** Runs and their tasks are kept 7 days; fixed for now, not a setting. */
  public static final int KEEP_DAYS = 7;

  private static final long KEEP_TIME = KEEP_DAYS * 24 * 60 * 60 * 1000L;

  private final long interval;

  public OptimizingExpiringExecutor(TableService tableService, int intervalHours) {
    super(tableService, 1);
    this.interval = intervalHours * 60 * 60 * 1000L;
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
  }

  private class Persistency extends PersistentBase {
    public void doExpiring(TableRuntime tableRuntime) {
      long expireTime = System.currentTimeMillis() - KEEP_TIME;
      long minProcessId = SnowflakeIdGenerator.getMinSnowflakeId(expireTime);
      doAsTransaction(
          () ->
              doAs(
                  TableProcessMapper.class,
                  mapper ->
                      mapper.deleteBefore(tableRuntime.getTableIdentifier().getId(), minProcessId)),
          () ->
              doAs(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.deleteProcessStateBefore(
                          tableRuntime.getTableIdentifier().getId(), minProcessId)),
          () ->
              doAs(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.deleteTaskRuntimesBefore(
                          tableRuntime.getTableIdentifier().getId(), minProcessId)),
          () ->
              doAs(
                  SnapshotExpiryProcessMapper.class,
                  mapper ->
                      mapper.deleteBefore(tableRuntime.getTableIdentifier().getId(), minProcessId)),
          () ->
              doAs(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.deleteOptimizingQuotaBefore(
                          tableRuntime.getTableIdentifier().getId(), minProcessId)));
    }
  }
}

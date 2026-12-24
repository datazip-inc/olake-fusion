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

package io.olake.fusion.perf.benchmark;

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * A 5-field Unix cron, in UTC, fired in this process. A firing that comes while the previous one
 * still runs is skipped, as a Kubernetes CronJob with {@code concurrencyPolicy: Forbid} does.
 */
final class CronJob implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(CronJob.class);
  private static final CronParser PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX));

  private final String name;
  private final ExecutionTime schedule;
  private final Runnable task;
  private final ScheduledExecutorService timer;

  CronJob(String name, String cron, Runnable task) {
    this.name = name;
    this.schedule = ExecutionTime.forCron(PARSER.parse(cron));
    this.task = task;
    ScheduledThreadPoolExecutor executor =
        new ScheduledThreadPoolExecutor(
            1,
            runnable -> {
              Thread thread = new Thread(runnable, name);
              thread.setDaemon(true);
              return thread;
            });
    // close() drops the next firing, and lets only a running one finish
    executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    this.timer = executor;
    scheduleNext();
    LOG.info("{}: cron {}", name, cron);
  }

  private void scheduleNext() {
    ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);
    schedule
        .nextExecution(now)
        .ifPresent(
            next ->
                timer.schedule(
                    this::fire,
                    Math.max(0, Duration.between(now, next).toMillis()),
                    TimeUnit.MILLISECONDS));
  }

  /** Runs the task on the timer's one thread: the next firing is scheduled only after it ends. */
  private void fire() {
    try {
      task.run();
    } catch (RuntimeException e) {
      LOG.error("{} failed: {}", name, e.getMessage(), e);
    }
    if (!timer.isShutdown()) {
      scheduleNext();
    }
  }

  /** Fires no more; a firing that runs is let finish. */
  @Override
  public void close() {
    timer.shutdown();
    try {
      timer.awaitTermination(1, TimeUnit.HOURS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}

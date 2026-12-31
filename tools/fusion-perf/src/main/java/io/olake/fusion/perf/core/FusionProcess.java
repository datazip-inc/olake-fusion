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

import java.util.Set;

/** One optimizing process (Run) as Fusion's optimizing-processes API returns it. */
public final class FusionProcess {
  /** Statuses after which a process never changes again (fusion-core ProcessStatus). */
  private static final Set<String> FINAL =
      Set.of("SUCCESS", "FAILED", "CLOSED", "CANCELED", "KILLED", "SKIPPED");

  private final String processId;
  private final String type;
  private final String status;
  private final long durationMs;
  private final long startTime;
  private final long finishTime;
  private final String failReason;

  public FusionProcess(
      String processId,
      String type,
      String status,
      long durationMs,
      long startTime,
      long finishTime,
      String failReason) {
    this.processId = processId;
    this.type = type;
    this.status = status;
    this.durationMs = durationMs;
    this.startTime = startTime;
    this.finishTime = finishTime;
    this.failReason = failReason;
  }

  /** Fusion's process id; ids grow over time. */
  public String processId() {
    return processId;
  }

  /** {@code MINOR}, {@code MAJOR} or {@code FULL}. */
  public String type() {
    return type;
  }

  /** Fusion's process status, for example {@code RUNNING} or {@code SUCCESS}. */
  public String status() {
    return status;
  }

  /** Finish time minus create time (the cron tick), or up to now while running. */
  public long durationMs() {
    return durationMs;
  }

  /** When Fusion created the run (the cron tick), in epoch milliseconds. */
  public long startTime() {
    return startTime;
  }

  /** When the run reached its final status, in epoch milliseconds; 0 while it runs. */
  public long finishTime() {
    return finishTime;
  }

  /** Why the run failed, or null. */
  public String failReason() {
    return failReason;
  }

  public boolean isFinal() {
    return FINAL.contains(status);
  }

  public boolean isSuccess() {
    return "SUCCESS".equals(status);
  }
}

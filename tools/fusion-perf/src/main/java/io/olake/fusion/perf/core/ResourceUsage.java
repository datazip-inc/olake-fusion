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

import java.time.Instant;
import java.util.List;
import java.util.Locale;

/**
 * Resources of one run. Executors: from the executor pods that ran during it (the run's start to
 * finish time in Fusion), counted from pod lifetimes read once after the run. Driver: the
 * difference between two readings of its container, one just before the run and one just after.
 */
public final class ResourceUsage {
  private final int executors;
  private final double executorCoreSeconds;
  private final int executorsOomKilled;
  private final Double driverCpuSeconds;
  private final Long driverMemoryStartBytes;
  private final Long driverMemoryEndBytes;

  /** @param driverCpuSeconds null, with the two memory values, when the driver was not measured */
  public ResourceUsage(
      int executors,
      double executorCoreSeconds,
      int executorsOomKilled,
      Double driverCpuSeconds,
      Long driverMemoryStartBytes,
      Long driverMemoryEndBytes) {
    this.executors = executors;
    this.executorCoreSeconds = executorCoreSeconds;
    this.executorsOomKilled = executorsOomKilled;
    this.driverCpuSeconds = driverCpuSeconds;
    this.driverMemoryStartBytes = driverMemoryStartBytes;
    this.driverMemoryEndBytes = driverMemoryEndBytes;
  }

  /** The usage of the pods that ran between {@code start} and {@code end}. */
  public static ResourceUsage of(List<ExecutorPods.Pod> pods, Instant start, Instant end) {
    int executors = 0;
    double coreSeconds = 0;
    int oomKilled = 0;
    for (ExecutorPods.Pod pod : pods) {
      Instant from = pod.started().isAfter(start) ? pod.started() : start;
      Instant podEnd = pod.finished() == null ? end : pod.finished();
      Instant to = podEnd.isBefore(end) ? podEnd : end;
      if (!to.isAfter(from)) {
        continue;
      }
      executors++;
      coreSeconds += pod.cores() * (to.toEpochMilli() - from.toEpochMilli()) / 1000.0;
      if (pod.oomKilled() && !pod.finished().isAfter(end)) {
        oomKilled++;
      }
    }
    return new ResourceUsage(executors, coreSeconds, oomKilled, null, null, null);
  }

  /**
   * This usage with the driver's: CPU-seconds and memory between a reading before the run and one
   * after it, of the same driver pod.
   *
   * @throws PerfException when the readings are of different pods (the driver restarted)
   */
  public ResourceUsage withDriver(DriverPod.Reading before, DriverPod.Reading after) {
    if (!before.pod().equals(after.pod())) {
      throw new PerfException(
          "the driver restarted during the run (" + before.pod() + ", then " + after.pod() + ")");
    }
    return new ResourceUsage(
        executors,
        executorCoreSeconds,
        executorsOomKilled,
        after.cpuSeconds() - before.cpuSeconds(),
        before.workingSetBytes(),
        after.workingSetBytes());
  }

  /** Executor pods that were running at some point of the run. */
  public int executors() {
    return executors;
  }

  /** Requested executor cores times the time each executor was running during the run. */
  public double executorCoreSeconds() {
    return executorCoreSeconds;
  }

  /** Executors of the run whose container was killed for running out of memory. */
  public int executorsOomKilled() {
    return executorsOomKilled;
  }

  /** The driver's CPU-seconds during the run, or null when the driver was not measured. */
  public Double driverCpuSeconds() {
    return driverCpuSeconds;
  }

  /** The driver's memory working set just before the run, or null. */
  public Long driverMemoryStartBytes() {
    return driverMemoryStartBytes;
  }

  /** The driver's memory working set just after the run, or null. */
  public Long driverMemoryEndBytes() {
    return driverMemoryEndBytes;
  }

  /** One line for the log. */
  public String describe() {
    String line =
        String.format(
            Locale.ROOT,
            "executors %d  executor core-seconds %.1f  OOM-killed %d",
            executors,
            executorCoreSeconds,
            executorsOomKilled);
    if (driverCpuSeconds == null) {
      return line;
    }
    return line
        + String.format(
            Locale.ROOT,
            "  driver CPU-seconds %.1f  driver memory start %.1f MiB  end %.1f MiB",
            driverCpuSeconds,
            mib(driverMemoryStartBytes),
            mib(driverMemoryEndBytes));
  }

  /** Bytes in MiB. */
  public static double mib(long bytes) {
    return bytes / (1024.0 * 1024.0);
  }
}

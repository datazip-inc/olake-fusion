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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Resources of one run. Executors: from the executor pods that ran during it (the run's start to
 * finish time in Fusion), counted from pod lifetimes read once after the run. Driver CPU: the
 * difference between two readings of its container, one just before the run and one just after.
 * Executor CPU: from the executors' CPU counters in the samples taken during the run. Memory: the
 * peak and average of the working-set samples taken during the run ({@link MemorySampler}); a peak
 * is the highest sample, so a spike between two samples is not in it.
 */
public final class ResourceUsage {
  private final int executors;
  private final double executorCoreSeconds;
  private final Double executorCpuSeconds;
  private final int executorsOomKilled;
  private final List<String> executorPods;
  private final Double driverCpuSeconds;
  private final Memory memory;

  /** Memory working sets during a run, in bytes; a value is null when it was not measured. */
  public static final class Memory {
    private final Long driverPeak;
    private final Long driverAvg;
    private final Long executorPeak;
    private final Long executorAvg;
    private final Long totalPeak;
    private final Long totalAvg;

    public Memory(
        Long driverPeak,
        Long driverAvg,
        Long executorPeak,
        Long executorAvg,
        Long totalPeak,
        Long totalAvg) {
      this.driverPeak = driverPeak;
      this.driverAvg = driverAvg;
      this.executorPeak = executorPeak;
      this.executorAvg = executorAvg;
      this.totalPeak = totalPeak;
      this.totalAvg = totalAvg;
    }

    /**
     * The statistics of the samples taken from {@code start} to {@code end}, or null when there is
     * none. Executor peak is the largest single executor (what its memory limit is compared with);
     * executor average is the sum of the live executors, averaged over the samples; total is the
     * driver plus every executor.
     */
    public static Memory of(List<MemorySampler.Sample> samples, Instant start, Instant end) {
      long driverPeak = -1;
      long driverSum = 0;
      int driverCount = 0;
      long executorPeak = 0;
      long executorSum = 0;
      long totalPeak = 0;
      long totalSum = 0;
      int count = 0;
      for (MemorySampler.Sample sample : samples) {
        if (sample.at().isBefore(start) || sample.at().isAfter(end)) {
          continue;
        }
        count++;
        long driver = sample.driverBytes() == null ? 0 : sample.driverBytes();
        if (sample.driverBytes() != null) {
          driverPeak = Math.max(driverPeak, driver);
          driverSum += driver;
          driverCount++;
        }
        long executors = 0;
        for (long bytes : sample.executorBytes().values()) {
          executorPeak = Math.max(executorPeak, bytes);
          executors += bytes;
        }
        executorSum += executors;
        totalPeak = Math.max(totalPeak, driver + executors);
        totalSum += driver + executors;
      }
      if (count == 0) {
        return null;
      }
      return new Memory(
          driverCount == 0 ? null : driverPeak,
          driverCount == 0 ? null : driverSum / driverCount,
          executorPeak,
          executorSum / count,
          totalPeak,
          totalSum / count);
    }

    public Long driverPeak() {
      return driverPeak;
    }

    public Long driverAvg() {
      return driverAvg;
    }

    /** The largest single executor's working set. */
    public Long executorPeak() {
      return executorPeak;
    }

    /** The live executors' working sets summed, averaged over the samples. */
    public Long executorAvg() {
      return executorAvg;
    }

    /** The driver's and every executor's working sets summed: the highest sample. */
    public Long totalPeak() {
      return totalPeak;
    }

    /** The driver's and every executor's working sets summed, averaged over the samples. */
    public Long totalAvg() {
      return totalAvg;
    }
  }

  /**
   * @param executorCpuSeconds null when the executors' CPU was not sampled
   * @param executorPods the pods counted in {@code executors}; for the report only, not stored
   * @param driverCpuSeconds null when the driver was not measured
   * @param memory null when memory was not sampled
   */
  public ResourceUsage(
      int executors,
      double executorCoreSeconds,
      Double executorCpuSeconds,
      int executorsOomKilled,
      List<String> executorPods,
      Double driverCpuSeconds,
      Memory memory) {
    this.executors = executors;
    this.executorCoreSeconds = executorCoreSeconds;
    this.executorCpuSeconds = executorCpuSeconds;
    this.executorsOomKilled = executorsOomKilled;
    this.executorPods = List.copyOf(executorPods);
    this.driverCpuSeconds = driverCpuSeconds;
    this.memory = memory;
  }

  /** The usage of the pods that ran between {@code start} and {@code end}. */
  public static ResourceUsage of(List<ExecutorPods.Pod> pods, Instant start, Instant end) {
    int executors = 0;
    double coreSeconds = 0;
    int oomKilled = 0;
    List<String> names = new ArrayList<>();
    for (ExecutorPods.Pod pod : pods) {
      Instant from = pod.started().isAfter(start) ? pod.started() : start;
      Instant podEnd = pod.finished() == null ? end : pod.finished();
      Instant to = podEnd.isBefore(end) ? podEnd : end;
      if (!to.isAfter(from)) {
        continue;
      }
      executors++;
      names.add(pod.name());
      coreSeconds += pod.cores() * (to.toEpochMilli() - from.toEpochMilli()) / 1000.0;
      if (pod.oomKilled() && !pod.finished().isAfter(end)) {
        oomKilled++;
      }
    }
    return new ResourceUsage(executors, coreSeconds, null, oomKilled, names, null, null);
  }

  /**
   * This usage with the driver's CPU-seconds between a reading before the run and one after it, of
   * the same driver pod.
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
        executorCpuSeconds,
        executorsOomKilled,
        executorPods,
        after.cpuSeconds() - before.cpuSeconds(),
        memory);
  }

  /** This usage with the run's memory. */
  public ResourceUsage withMemory(Memory runMemory) {
    return new ResourceUsage(
        executors,
        executorCoreSeconds,
        executorCpuSeconds,
        executorsOomKilled,
        executorPods,
        driverCpuSeconds,
        runMemory);
  }

  /** This usage with the executors' CPU-seconds during the run. */
  public ResourceUsage withExecutorCpu(Double runExecutorCpuSeconds) {
    return new ResourceUsage(
        executors,
        executorCoreSeconds,
        runExecutorCpuSeconds,
        executorsOomKilled,
        executorPods,
        driverCpuSeconds,
        memory);
  }

  /**
   * The CPU-seconds the executors used from {@code start} to {@code end}, or null when no sample
   * falls in it: per executor pod, its counter at the last sample up to {@code end}, minus its
   * counter at the last sample up to {@code start} (0 for a pod that started during the run).
   * Samples are moments, so up to one sampling interval at the end of each pod is missed.
   */
  public static Double executorCpuSeconds(
      List<MemorySampler.Sample> samples, Instant start, Instant end) {
    Map<String, Double> atStart = new HashMap<>();
    Map<String, Double> atEnd = new HashMap<>();
    boolean any = false;
    for (MemorySampler.Sample sample : samples) {
      if (sample.at().isAfter(end)) {
        continue;
      }
      if (sample.at().isAfter(start)) {
        any = true;
        atEnd.putAll(sample.executorCpuSeconds());
      } else {
        atStart.putAll(sample.executorCpuSeconds());
      }
    }
    if (!any) {
      return null;
    }
    double total = 0;
    for (Map.Entry<String, Double> pod : atEnd.entrySet()) {
      total += pod.getValue() - atStart.getOrDefault(pod.getKey(), 0.0);
    }
    return total;
  }

  /** Executor pods that were running at some point of the run. */
  public int executors() {
    return executors;
  }

  /** Requested executor cores times the time each executor was running during the run. */
  public double executorCoreSeconds() {
    return executorCoreSeconds;
  }

  /**
   * CPU-seconds the executors actually used during the run (unlike {@link #executorCoreSeconds},
   * time spent waiting is not in it), or null when it was not sampled.
   */
  public Double executorCpuSeconds() {
    return executorCpuSeconds;
  }

  /** Executors of the run whose container was killed for running out of memory. */
  public int executorsOomKilled() {
    return executorsOomKilled;
  }

  /** The names of the executor pods of the run; empty when read from a baseline. */
  public List<String> executorPods() {
    return executorPods;
  }

  /** The driver's CPU-seconds during the run, or null when the driver was not measured. */
  public Double driverCpuSeconds() {
    return driverCpuSeconds;
  }

  /** Memory during the run, or null when it was not sampled. */
  public Memory memory() {
    return memory;
  }

  /** One line for the log. */
  public String describe() {
    StringBuilder line =
        new StringBuilder(
            String.format(
                Locale.ROOT,
                "executors %d  executor core-seconds %.1f  OOM-killed %d",
                executors,
                executorCoreSeconds,
                executorsOomKilled));
    if (executorCpuSeconds != null) {
      line.append(String.format(Locale.ROOT, "  executor CPU-seconds %.1f", executorCpuSeconds));
    }
    if (driverCpuSeconds != null) {
      line.append(String.format(Locale.ROOT, "  driver CPU-seconds %.1f", driverCpuSeconds));
    }
    if (memory != null) {
      line.append(
          String.format(
              Locale.ROOT,
              "  memory peak/avg MiB: driver %s/%s  executor %s/%s  total %s/%s",
              mibText(memory.driverPeak),
              mibText(memory.driverAvg),
              mibText(memory.executorPeak),
              mibText(memory.executorAvg),
              mibText(memory.totalPeak),
              mibText(memory.totalAvg)));
    }
    return line.toString();
  }

  private static String mibText(Long bytes) {
    return bytes == null ? "-" : String.format(Locale.ROOT, "%.0f", mib(bytes));
  }

  /** Bytes in MiB, or null. */
  public static Double mib(Long bytes) {
    return bytes == null ? null : bytes / (1024.0 * 1024.0);
  }
}

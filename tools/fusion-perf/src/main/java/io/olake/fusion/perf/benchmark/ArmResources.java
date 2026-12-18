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

import io.olake.fusion.perf.core.ExecutorPods;
import io.olake.fusion.perf.core.Kubectl;
import io.olake.fusion.perf.core.MemorySampler;
import io.olake.fusion.perf.core.ResourceUsage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;

/**
 * The Spark pods of one arm's compaction (its own Kubernetes namespace), measured with the
 * regression test's readers: executor pods, and driver and executor memory sampled from cAdvisor
 * for the whole benchmark.
 */
final class ArmResources implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArmResources.class);
  private static final Duration SAMPLE_INTERVAL = Duration.ofSeconds(5);

  private final ExecutorPods executorPods;
  private final MemorySampler memory;

  ArmResources(String kubectl) {
    this.executorPods = new ExecutorPods(new Kubectl(kubectl));
    this.memory = new MemorySampler(new Kubectl(kubectl), SAMPLE_INTERVAL);
    memory.start();
  }

  /**
   * The row of a compaction run of {@code type} from {@code start} to {@code end}; resources that
   * cannot be read are empty.
   */
  CommitRow row(String type, String detail, Instant start, Instant end) {
    Integer executors = null;
    Double cores = null;
    Double coreSeconds = null;
    try {
      double requested = 0;
      for (ExecutorPods.Pod pod : executorPods.list()) {
        Instant podEnd = pod.finished() == null ? end : pod.finished();
        if (pod.started().isBefore(end) && podEnd.isAfter(start)) {
          requested += pod.cores();
        }
      }
      ResourceUsage usage = ResourceUsage.of(executorPods.list(), start, end);
      executors = usage.executors();
      coreSeconds = usage.executorCoreSeconds();
      cores = requested;
    } catch (RuntimeException e) {
      LOG.warn("executors not read for {} to {}: {}", start, end, e.getMessage());
    }
    // null when no sample falls in the run: one shorter than the sampling interval
    ResourceUsage.Memory runMemory = ResourceUsage.Memory.of(memory.samples(), start, end);
    Long memoryBytes = runMemory == null ? null : runMemory.totalPeak();
    return CommitRow.compaction(
        type, detail, start, end, executors, memoryBytes, cores, coreSeconds);
  }

  @Override
  public void close() {
    memory.stop();
  }
}

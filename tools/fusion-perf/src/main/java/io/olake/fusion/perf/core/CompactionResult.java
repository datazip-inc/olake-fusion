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

import java.util.Optional;

/**
 * The outcome of one compaction run: its duration when it ran as expected, otherwise the reason it
 * cannot be measured.
 */
public final class CompactionResult {
  private final CompactionType type;
  private final String processId;
  private final Long durationMs;
  private final String error;
  private final ResourceUsage resources;

  private CompactionResult(
      CompactionType type,
      String processId,
      Long durationMs,
      String error,
      ResourceUsage resources) {
    this.type = type;
    this.processId = processId;
    this.durationMs = durationMs;
    this.error = error;
    this.resources = resources;
  }

  public static CompactionResult measured(CompactionType type, String processId, long durationMs) {
    return new CompactionResult(type, processId, durationMs, null, null);
  }

  public static CompactionResult failed(CompactionType type, String processId, String error) {
    return new CompactionResult(type, processId, null, error, null);
  }

  /** This result with the run's executor resources. */
  public CompactionResult withResources(ResourceUsage usage) {
    return new CompactionResult(type, processId, durationMs, error, usage);
  }

  /** The requested compaction type. */
  public CompactionType type() {
    return type;
  }

  /** The engine's id of the run, or null when no run was seen. */
  public String processId() {
    return processId;
  }

  /** The run's duration, or null on error. */
  public Long durationMs() {
    return durationMs;
  }

  /** Why the run cannot be measured, or null. */
  public String error() {
    return error;
  }

  /** The run's executor resources, or null when they were not measured. */
  public ResourceUsage resources() {
    return resources;
  }

  public Optional<String> errorReason() {
    return Optional.ofNullable(error);
  }
}

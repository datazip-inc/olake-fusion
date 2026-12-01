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

package io.olake.fusion.benchmark;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

/** Runs and records the queries of one arm query pod (R9). */
public class QueryRecorder {
  private final String arm;
  private boolean recorded;

  public QueryRecorder(String arm) {
    this.arm = arm;
  }

  /**
   * Runs the query and returns its row; the first row of a recorder is not warm (the pod's
   * warm-up).
   */
  public QueryRow record(Instant time, Duration compactionTime, Callable<?> query) {
    long start = System.nanoTime();
    Long runtimeMs = null;
    String error = null;
    try {
      query.call();
      runtimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    } catch (Exception e) {
      // a failed query is a result too: its row carries the error (E11)
      error = e.getMessage() != null ? e.getMessage() : e.toString();
    }
    boolean warm = recorded;
    recorded = true;
    return new QueryRow(arm, time, runtimeMs, compactionTime, warm, error);
  }
}

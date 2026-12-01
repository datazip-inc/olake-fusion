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

/** One row of queries-&lt;arm&gt;.csv (R9); runtimeMs is null for a failed query. */
public final class QueryRow {
  private final String arm;
  private final Instant time;
  private final Long runtimeMs;
  private final Duration compactionTime;
  private final boolean warm;
  private final String error;

  public QueryRow(
      String arm,
      Instant time,
      Long runtimeMs,
      Duration compactionTime,
      boolean warm,
      String error) {
    this.arm = arm;
    this.time = time;
    this.runtimeMs = runtimeMs;
    this.compactionTime = compactionTime;
    this.warm = warm;
    this.error = error;
  }

  public String arm() {
    return arm;
  }

  public Instant time() {
    return time;
  }

  public Long runtimeMs() {
    return runtimeMs;
  }

  public Duration compactionTime() {
    return compactionTime;
  }

  public boolean warm() {
    return warm;
  }

  public String error() {
    return error;
  }
}

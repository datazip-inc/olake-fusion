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

import java.time.Instant;

/** One row of compactions-&lt;arm&gt;.csv (R12); usage values are null when unknown. */
public final class CompactionRow {
  private final String arm;
  private final Instant startTime;
  private final Instant endTime;
  private final String status;
  private final Integer executorsUsed;
  private final Long memoryUsed;
  private final Integer coresUsed;

  public CompactionRow(
      String arm,
      Instant startTime,
      Instant endTime,
      String status,
      Integer executorsUsed,
      Long memoryUsed,
      Integer coresUsed) {
    this.arm = arm;
    this.startTime = startTime;
    this.endTime = endTime;
    this.status = status;
    this.executorsUsed = executorsUsed;
    this.memoryUsed = memoryUsed;
    this.coresUsed = coresUsed;
  }

  public String arm() {
    return arm;
  }

  public Instant startTime() {
    return startTime;
  }

  public Instant endTime() {
    return endTime;
  }

  public String status() {
    return status;
  }

  public Integer executorsUsed() {
    return executorsUsed;
  }

  public Long memoryUsed() {
    return memoryUsed;
  }

  public Integer coresUsed() {
    return coresUsed;
  }
}

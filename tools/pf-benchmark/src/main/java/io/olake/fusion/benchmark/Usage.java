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

import java.util.Objects;

/** Resources a compaction run used (R12). */
public final class Usage {
  private final int executorsUsed;
  private final int coresUsed;
  private final long memoryUsed;

  public Usage(int executorsUsed, int coresUsed, long memoryUsed) {
    this.executorsUsed = executorsUsed;
    this.coresUsed = coresUsed;
    this.memoryUsed = memoryUsed;
  }

  public int executorsUsed() {
    return executorsUsed;
  }

  public int coresUsed() {
    return coresUsed;
  }

  public long memoryUsed() {
    return memoryUsed;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof Usage)) {
      return false;
    }
    Usage that = (Usage) o;
    return Objects.equals(executorsUsed, that.executorsUsed)
        && Objects.equals(coresUsed, that.coresUsed)
        && Objects.equals(memoryUsed, that.memoryUsed);
  }

  @Override
  public int hashCode() {
    return Objects.hash(executorsUsed, coresUsed, memoryUsed);
  }

  @Override
  public String toString() {
    return "Usage{"
        + "executorsUsed="
        + executorsUsed
        + ", "
        + "coresUsed="
        + coresUsed
        + ", "
        + "memoryUsed="
        + memoryUsed
        + "}";
  }
}

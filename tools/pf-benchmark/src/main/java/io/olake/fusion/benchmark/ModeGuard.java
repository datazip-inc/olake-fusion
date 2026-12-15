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

import org.apache.iceberg.Table;

/** Checks --compaction and the query runner start on a loaded table (E1). */
public final class ModeGuard {
  private ModeGuard() {}

  /** @throws BenchmarkException "S0 missing" when the table has no snapshot */
  public static void requireS0(Table table) {
    if (table.currentSnapshot() == null) {
      throw new BenchmarkException(table.name() + ": S0 missing; run --load first");
    }
  }
}

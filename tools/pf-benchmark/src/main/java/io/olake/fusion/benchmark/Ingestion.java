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

/** One --ingestion firing on a table that has S0. */
public final class Ingestion {
  private Ingestion() {}

  /**
   * Applies the first set not yet in the table.
   *
   * @return the applied set number
   * @throws BenchmarkException "no set k+1 prepared" when that set is missing (E18)
   */
  public static int runOnce(Table table, InputSets sets) {
    table.refresh();
    int next = LastAppliedSet.read(table) + 1;
    CdcSet set =
        sets.set(next).orElseThrow(() -> new BenchmarkException("no set " + next + " prepared"));
    CdcSetApplier.apply(table, next, set);
    return next;
  }
}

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

/** Decides whether --ingestion may load S0 (R13, E1). */
public final class IngestionGuard {
  public enum Decision {
    LOAD_S0,
    PROCEED
  }

  private IngestionGuard() {}

  /**
   * @throws BenchmarkException "table missing mid-run; start a new run" when the table has no S0
   *     and the run has result files
   */
  public static Decision decide(boolean tableHasS0, boolean resultsExist) {
    if (tableHasS0) {
      return Decision.PROCEED;
    }
    if (resultsExist) {
      throw new BenchmarkException("table missing mid-run; start a new run");
    }
    return Decision.LOAD_S0;
  }
}

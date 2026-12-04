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

package io.olake.fusion.server.health;

import io.olake.fusion.table.TableHealth;

/** Status values of a table's health and of one check. */
public final class HealthStatus {
  // table
  public static final String HEALTHY = "HEALTHY";
  public static final String WARNING = "WARNING";
  public static final String CRITICAL = "CRITICAL";
  public static final String NOT_DETERMINED = "NOT_DETERMINED";
  // check (WARNING and CRITICAL are shared with the table)
  public static final String OK = "OK";

  // the table is Healthy from this score up, Warning from WARNING_SCORE up
  public static final int HEALTHY_SCORE = 80;
  public static final int WARNING_SCORE = 50;

  private HealthStatus() {}

  /** A table's status from its stored health; NOT_DETERMINED when not checked yet. */
  public static String of(TableHealth health) {
    return health == null ? NOT_DETERMINED : health.getStatus();
  }

  /** Table status from its score, and whether any check is Critical. */
  public static String ofScore(int score, boolean anyCriticalCheck) {
    if (score >= HEALTHY_SCORE) {
      return anyCriticalCheck ? WARNING : HEALTHY;
    }
    return score >= WARNING_SCORE ? WARNING : CRITICAL;
  }

  /** A check's status from its value and limits; a null warning limit means none. */
  public static String ofValue(double value, Double warning, double critical) {
    if (value >= critical) {
      return CRITICAL;
    }
    return warning != null && value >= warning ? WARNING : OK;
  }

  /** How bad a check status is: OK 0, WARNING 1, CRITICAL 2. */
  public static int rank(String status) {
    return CRITICAL.equals(status) ? 2 : WARNING.equals(status) ? 1 : 0;
  }
}

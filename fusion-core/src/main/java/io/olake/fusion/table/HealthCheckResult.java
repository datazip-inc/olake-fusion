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

package io.olake.fusion.table;

/** The stored result of one health check, part of {@link TableHealth}. */
public class HealthCheckResult {
  // check id, e.g. SMALL_FILES
  private String check;
  // OK, WARNING or CRITICAL
  private String status;
  // the measured value: a ratio (0-1) or, for snapshot buildup, a count
  private double value;
  // null when the check has no limit at that level
  private Double warningLimit;
  private Double criticalLimit;
  // latency this check adds to a query vs a clean table, e.g. 0.25 = 25% slower; 0 = none
  private double addedLatency;

  public String getCheck() {
    return check;
  }

  public void setCheck(String check) {
    this.check = check;
  }

  public String getStatus() {
    return status;
  }

  public void setStatus(String status) {
    this.status = status;
  }

  public double getValue() {
    return value;
  }

  public void setValue(double value) {
    this.value = value;
  }

  public Double getWarningLimit() {
    return warningLimit;
  }

  public void setWarningLimit(Double warningLimit) {
    this.warningLimit = warningLimit;
  }

  public Double getCriticalLimit() {
    return criticalLimit;
  }

  public void setCriticalLimit(Double criticalLimit) {
    this.criticalLimit = criticalLimit;
  }

  public double getAddedLatency() {
    return addedLatency;
  }

  public void setAddedLatency(double addedLatency) {
    this.addedLatency = addedLatency;
  }
}

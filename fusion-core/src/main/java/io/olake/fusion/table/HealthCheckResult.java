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

/**
 * The stored result of one health check, part of {@link TableHealth}.
 *
 * @param check check id, e.g. SMALL_FILES
 * @param status OK, WARNING or CRITICAL
 * @param value the measured value: a ratio (0-1) or, for snapshot buildup, a count
 * @param warningLimit null when the check has no limit at that level
 * @param criticalLimit null when the check has no limit at that level
 * @param addedLatency latency this check adds to a query vs a clean table, e.g. 0.25 = 25% slower;
 *     0 = none
 */
public record HealthCheckResult(
    String check,
    String status,
    double value,
    Double warningLimit,
    Double criticalLimit,
    double addedLatency) {}

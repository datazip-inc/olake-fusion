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

package io.olake.fusion.table.descriptor;

/**
 * A table's health and totals at one point of a run: before it was planned, or after it. Stored as
 * JSON in the run summary; Jackson reads it through the record's constructor, and a field missing
 * from older JSON is 0 or null.
 *
 * @param smallFiles small files a run can merge, as the SMALL_FILES check counts them
 */
public record RunHealthInfo(
    Integer score,
    String snapshotId,
    long dataFiles,
    long smallFiles,
    long dataSize,
    long equalityDeleteFiles,
    long positionDeleteFiles,
    long records) {}

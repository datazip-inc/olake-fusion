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

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;

import java.util.List;

class TestResultsFile {
  private static final String HEADER = "arm,time,runtime,compaction_time,warm,error";
  private static final String PATH = "mem://results/run-1/queries-spark.csv";

  @Test
  void appendKeepsEarlierRows() {
    InMemoryFileIO io = new InMemoryFileIO();
    ResultsFile file = new ResultsFile(io, PATH, HEADER);
    file.append("spark,2026-11-30T10:00:00Z,1200,0,false,");
    file.append("spark,2026-11-30T10:03:00Z,1100,0,true,");

    // a new writer, as after a pod restart, reads what is stored
    new ResultsFile(io, PATH, HEADER).append("spark,2026-11-30T10:06:00Z,1150,0,true,");

    assertEquals(
        List.of(
            HEADER,
            "spark,2026-11-30T10:00:00Z,1200,0,false,",
            "spark,2026-11-30T10:03:00Z,1100,0,true,",
            "spark,2026-11-30T10:06:00Z,1150,0,true,"),
        new ResultsFile(io, PATH, HEADER).lines());
  }
}

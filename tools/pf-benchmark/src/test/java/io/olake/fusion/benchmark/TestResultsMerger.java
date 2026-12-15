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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

class TestResultsMerger {
  private static final String RUN = "mem://results/merge-run";
  private static final String QUERIES = "arm,time,runtime,compaction_time,warm,error";
  private static final String COMPACTIONS =
      "arm,start_time,end_time,status,executors_used,memory_used,cores_used";

  @Test
  void mergesPerArmFiles() {
    InMemoryFileIO io = new InMemoryFileIO();
    put(io, "queries-spark.csv", QUERIES, "spark,2026-11-30T10:00:00Z,1200,0,false,");
    put(
        io,
        "queries-fusion.csv",
        QUERIES,
        "fusion,2026-11-30T10:00:00Z,900,0,false,",
        "fusion,2026-11-30T10:03:00Z,850,60000,true,");
    put(
        io,
        "compactions-spark.csv",
        COMPACTIONS,
        "spark,2026-11-30T10:00:00Z,2026-11-30T10:04:00Z,SUCCESS,4,1024,16");
    put(
        io,
        "compactions-fusion.csv",
        COMPACTIONS,
        "fusion,2026-11-30T10:01:00Z,2026-11-30T10:02:00Z,CLOSED,1,512,2");

    ResultsMerger.merge(io, RUN);

    List<String> queries = read(io, "queries.csv");
    assertEquals(QUERIES, queries.get(0));
    assertEquals(
        Set.of(
            "spark,2026-11-30T10:00:00Z,1200,0,false,",
            "fusion,2026-11-30T10:00:00Z,900,0,false,",
            "fusion,2026-11-30T10:03:00Z,850,60000,true,"),
        Set.copyOf(queries.subList(1, queries.size())));
    assertEquals(4, queries.size());
    List<String> compactions = read(io, "compactions.csv");
    assertEquals(COMPACTIONS, compactions.get(0));
    assertEquals(3, compactions.size());
  }

  private static void put(InMemoryFileIO io, String name, String... lines) {
    io.addFile(
        RUN + "/" + name, (String.join("\n", lines) + "\n").getBytes(StandardCharsets.UTF_8));
  }

  private static List<String> read(InMemoryFileIO io, String name) {
    try (InputStream in = io.newInputFile(RUN + "/" + name).newStream()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}

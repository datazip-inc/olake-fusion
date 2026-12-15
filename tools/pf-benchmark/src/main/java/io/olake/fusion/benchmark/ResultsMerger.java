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

import org.apache.iceberg.io.FileIO;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Merges the per-arm files of a run into queries.csv and compactions.csv (R10, D-7). */
public final class ResultsMerger {
  private static final List<String> ARMS = List.of("spark", "fusion");

  private ResultsMerger() {}

  public static void merge(FileIO io, String runDir) {
    mergeInto(io, runDir, "queries");
    mergeInto(io, runDir, "compactions");
  }

  /** Writes <kind>.csv from <kind>-spark.csv and <kind>-fusion.csv; a missing file is skipped. */
  private static void mergeInto(FileIO io, String runDir, String kind) {
    List<String> merged = new ArrayList<>();
    for (String arm : ARMS) {
      String path = runDir + "/" + kind + "-" + arm + ".csv";
      if (!ResultsFile.exists(io, path)) {
        continue;
      }
      List<String> lines = ResultsFile.readLines(io, path);
      if (merged.isEmpty() && !lines.isEmpty()) {
        merged.add(lines.get(0));
      }
      merged.addAll(lines.subList(Math.min(1, lines.size()), lines.size()));
    }
    String target = runDir + "/" + kind + ".csv";
    try (OutputStream out = io.newOutputFile(target).createOrOverwrite()) {
      out.write((String.join("\n", merged) + "\n").getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write " + target, e);
    }
  }
}

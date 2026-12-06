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

package io.olake.fusion.perf.core;

import org.apache.iceberg.Files;

import java.nio.file.Path;
import java.util.Optional;

/** The prepared CDC sets. */
public interface InputSets {
  /** Set k, or empty when it is not prepared. */
  Optional<CdcSet> set(int k);

  /**
   * Sets in a local directory written by {@code scripts/prepare_inputs.py}: {@code rf1/set-<k>.tbl}
   * (rows to insert) and {@code rf3/set-<k>.tbl} (keys to update).
   */
  static InputSets localDirectory(Path dir) {
    return k -> {
      Path rf1 = dir.resolve("rf1").resolve("set-" + k + ".tbl");
      Path rf3 = dir.resolve("rf3").resolve("set-" + k + ".tbl");
      if (!java.nio.file.Files.isRegularFile(rf1) || !java.nio.file.Files.isRegularFile(rf3)) {
        return Optional.empty();
      }
      return Optional.of(
          new CdcSet(Files.localInput(rf1.toFile()), Files.localInput(rf3.toFile())));
    };
  }
}

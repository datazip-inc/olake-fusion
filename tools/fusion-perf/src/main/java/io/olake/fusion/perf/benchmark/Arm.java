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

package io.olake.fusion.perf.benchmark;

import java.util.Locale;

/** The two arms of the benchmark: the same table and CDC, compacted by Fusion or by Spark. */
public enum Arm {
  FUSION,
  SPARK;

  /** The arm's table name, in the benchmark's namespace. */
  public String tableName() {
    return "lineitem_" + name().toLowerCase(Locale.ROOT);
  }

  /** Parses {@code FUSION} or {@code SPARK}, in any case. */
  public static Arm parse(String name) {
    try {
      return valueOf(name.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("arm must be FUSION or SPARK, got " + name);
    }
  }
}

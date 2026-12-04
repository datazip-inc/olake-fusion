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

/** The two arms of the benchmark. */
public enum Arm {
  SPARK("spark"),
  FUSION("fusion");

  private final String id;

  Arm(String id) {
    this.id = id;
  }

  /** The name used in configuration keys, file names and result rows. */
  public String id() {
    return id;
  }

  public static Arm parse(String id) {
    for (Arm arm : values()) {
      if (arm.id.equals(id)) {
        return arm;
      }
    }
    throw new BenchmarkException("Unknown arm '" + id + "'; use spark or fusion");
  }
}

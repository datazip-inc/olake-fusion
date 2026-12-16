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

import java.util.Locale;

/** Fusion's compaction types; OLake-UI calls them Lite, Medium and Full. */
public enum CompactionType {
  MINOR("self-optimizing.minor.trigger.cron"),
  MAJOR("self-optimizing.major.trigger.cron"),
  FULL("self-optimizing.full.trigger.cron");

  private final String cronProperty;

  CompactionType(String cronProperty) {
    this.cronProperty = cronProperty;
  }

  /** The table property holding this type's cron (fusion-core TableProperties). */
  public String cronProperty() {
    return cronProperty;
  }

  /** Parses {@code minor}, {@code major} or {@code full}, in any case. */
  public static CompactionType parse(String name) {
    try {
      return valueOf(name.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new PerfException("Unknown compaction type '" + name + "' (minor, major or full)", e);
    }
  }
}

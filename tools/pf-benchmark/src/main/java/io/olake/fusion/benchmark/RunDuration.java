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

import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The time limit of a run (run.duration, R15): a number and a unit, for example 3h or 90m. */
public final class RunDuration {
  private static final Pattern FORMAT = Pattern.compile("(\\d+)([smhd])");

  private RunDuration() {}

  /** @throws BenchmarkException naming run.duration when the value is not like 3h, 90m, 1d, 45s */
  public static Duration parse(String value) {
    Matcher matcher = FORMAT.matcher(value == null ? "" : value.trim());
    if (!matcher.matches() || Long.parseLong(matcher.group(1)) == 0) {
      throw new BenchmarkException(
          "Invalid run.duration '" + value + "': use a positive number and s, m, h or d, like 3h");
    }
    long amount = Long.parseLong(matcher.group(1));
    switch (matcher.group(2)) {
      case "s":
        return Duration.ofSeconds(amount);
      case "m":
        return Duration.ofMinutes(amount);
      case "h":
        return Duration.ofHours(amount);
      default:
        return Duration.ofDays(amount);
    }
  }
}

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

import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Finds the Fusion Run id in an optimizer Spark job description (R12). */
public final class FusionJobMatcher {
  /** Fusion's optimizer job description holds the task id as OptimizingTaskId(processId:N, ...). */
  private static final Pattern RUN_ID = Pattern.compile("OptimizingTaskId\\(processId:(\\d+),");

  private FusionJobMatcher() {}

  public static OptionalLong runId(String jobDescription) {
    if (jobDescription == null) {
      return OptionalLong.empty();
    }
    Matcher matcher = RUN_ID.matcher(jobDescription);
    return matcher.find()
        ? OptionalLong.of(Long.parseLong(matcher.group(1)))
        : OptionalLong.empty();
  }
}

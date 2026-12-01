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

import java.util.List;
import java.util.Map;

/** The report written by --stop (R10). */
public final class Report {
  private static final String SPARK = "spark";
  private static final String FUSION = "fusion";

  private Report() {}

  /** @param setsApplied latest set number per arm, keyed "spark" and "fusion" */
  public static String render(
      String configText, Map<String, Integer> setsApplied, List<String> deletedJobs) {
    StringBuilder report = new StringBuilder();
    report
        .append("sets applied: spark ")
        .append(setsApplied.get(SPARK))
        .append(", fusion ")
        .append(setsApplied.get(FUSION))
        .append('\n');
    report.append("jobs deleted at stop: ");
    report.append(deletedJobs.isEmpty() ? "none" : String.join(", ", deletedJobs));
    report.append("\n\nconfiguration:\n").append(configText).append('\n');
    return report.toString();
  }
}

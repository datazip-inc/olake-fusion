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

import org.apache.spark.sql.SparkSession;

import java.util.Map;

/** Local Spark sessions with the arm's REST catalog registered as "bench" (D-10). */
final class SparkSessions {
  static final String CATALOG = "bench";
  static final String COMPACTION_PREFIX = "compaction.spark.";

  private SparkSessions() {}

  /**
   * @param confPrefix Spark settings of the mode, for example "query.spark." or
   *     "compaction.spark."; spark.master defaults to local[*] (the query pods), the Spark arm's
   *     compaction sets k8s://... (D-14)
   */
  static SparkSession create(BenchmarkEnv env, Arm arm, String appName, String confPrefix) {
    SparkSession.Builder builder =
        SparkSession.builder()
            .appName(appName)
            .master("local[*]")
            .config("spark.sql.catalog." + CATALOG, "org.apache.iceberg.spark.SparkCatalog");
    for (Map.Entry<String, String> entry : env.catalogProperties(arm).entrySet()) {
      builder.config("spark.sql.catalog." + CATALOG + "." + entry.getKey(), entry.getValue());
    }
    for (Map.Entry<String, String> entry : env.config().withPrefix(confPrefix).entrySet()) {
      builder.config("spark." + entry.getKey(), entry.getValue());
    }
    // Kubernetes client mode (D-14): this pod is the driver; executors connect back to its IP, and
    // naming the driver pod makes Kubernetes delete the executors together with it.
    String podIp = System.getenv("POD_IP");
    if (podIp != null) {
      builder.config("spark.driver.host", podIp).config("spark.driver.bindAddress", podIp);
    }
    String podName = System.getenv("POD_NAME");
    if (podName != null) {
      builder.config("spark.kubernetes.driver.pod.name", podName);
    }
    return builder.getOrCreate();
  }

  /** The table name in Spark SQL. */
  static String tableName(BenchmarkEnv env) {
    return CATALOG + "." + env.tableId();
  }
}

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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class TestBenchmarkConfig {

  /** Key names are provisional until plan.md fixes them (design section 3). */
  private static Map<String, String> valid() {
    Map<String, String> properties = new HashMap<>();
    properties.put("run.id", "run-1");
    properties.put("results.location", "s3://bench/results/run-1/");
    properties.put("input.location", "s3://bench/tpch/sf1/");
    properties.put("catalog.spark.uri", "http://rest-spark:8181");
    properties.put("catalog.fusion.uri", "http://rest-fusion:8181");
    properties.put("ingestion.cron", "*/2 * * * *");
    properties.put("query.cron", "*/3 * * * *");
    properties.put("compaction.spark.cron", "0 * * * *");
    return properties;
  }

  @Test
  void missingOrInvalidKeyFailsNamingKey() {
    Map<String, String> missing = valid();
    missing.remove("results.location");
    BenchmarkException missingError =
        assertThrows(BenchmarkException.class, () -> BenchmarkConfig.parse(missing));
    assertTrue(missingError.getMessage().contains("results.location"), missingError.getMessage());

    Map<String, String> invalid = valid();
    invalid.put("query.cron", "every three minutes");
    BenchmarkException invalidError =
        assertThrows(BenchmarkException.class, () -> BenchmarkConfig.parse(invalid));
    assertTrue(invalidError.getMessage().contains("query.cron"), invalidError.getMessage());
  }

  @Test
  void invalidNumberFailsNamingKey() {
    for (String key : new String[] {"fusion.target-size-bytes", "stop.timeout-seconds"}) {
      Map<String, String> invalid = valid();
      invalid.put(key, "512MB");
      BenchmarkException e =
          assertThrows(BenchmarkException.class, () -> BenchmarkConfig.parse(invalid), key);
      assertTrue(e.getMessage().contains(key), e.getMessage());
    }
  }
}

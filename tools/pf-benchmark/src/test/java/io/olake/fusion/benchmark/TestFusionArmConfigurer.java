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

import static io.olake.fusion.benchmark.BenchmarkFixtures.LINEITEM;
import static io.olake.fusion.benchmark.BenchmarkFixtures.catalog;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;

class TestFusionArmConfigurer {
  @TempDir Path dir;

  @Test
  void setsOptimizingProperties() {
    Table table = catalog(dir).createTable(TableIdentifier.of("tpch", "lineitem"), LINEITEM);

    FusionArmConfigurer.configure(
        table, new FusionArmSettings("0 * * * *", "0 */8 * * *", null, 536870912L));

    table.refresh();
    Map<String, String> properties = table.properties();
    assertEquals("true", properties.get("self-optimizing.enabled"));
    assertEquals("0 * * * *", properties.get("self-optimizing.minor.trigger.cron"));
    assertEquals("0 */8 * * *", properties.get("self-optimizing.major.trigger.cron"));
    assertEquals("", properties.get("self-optimizing.full.trigger.cron"));
    assertEquals("536870912", properties.get("self-optimizing.target-size"));
    assertEquals("1.0", properties.get("self-optimizing.quota"));
  }
}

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

package io.olake.fusion.server.dashboard;

import io.olake.fusion.server.table.HealthApiTestBase;
import io.olake.fusion.table.TableHealth;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.Table;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.IntStream;

/** API 1: GET /overview/summary, the health tiers of the lake. */
public class TestOverviewSummaryApi extends HealthApiTestBase {

  @Test
  public void countsTablesPerTierAndOldestCheck() throws IOException {
    // HEALTHY: files at target size, nothing deleted
    Table healthy = createTable("demo", "healthy", false, SMALL_TARGET);
    append(healthy, 0, 2, 20);
    // CRITICAL: a fifth of the rows deleted by equality deletes
    Table deletes = createTable("demo", "deletes", false, SMALL_TARGET);
    append(deletes, 0, 1, 50);
    equalityDeletes(deletes, IntStream.range(0, 10).toArray());
    // never checked: only in notDetermined
    append(createTable("demo", "unchecked"), 0, 1, 10);
    // optimizing off
    Map<String, String> off = new HashMap<>(SMALL_TARGET);
    off.put("self-optimizing.enabled", "false");
    append(createTable("shop", "off", false, off), 0, 1, 10);

    TableHealth first = check("demo", "healthy");
    TableHealth second = check("demo", "deletes");
    check("shop", "off");
    Assert.assertEquals("HEALTHY", first.getStatus());
    Assert.assertEquals("CRITICAL", second.getStatus());

    JsonNode summary = get("/api/ams/v1/overview/summary").result();
    JsonNode health = summary.get("health");
    Assert.assertEquals(2, health.get("healthy").asInt());
    Assert.assertEquals(0, health.get("warning").asInt());
    Assert.assertEquals(1, health.get("critical").asInt());
    Assert.assertEquals(1, health.get("notDetermined").asInt());
    Assert.assertEquals(1, health.get("optimizingOff").asInt());
    Assert.assertEquals("oldest check", first.getCheckedAt(), health.get("checkedAt").asLong());
    Assert.assertEquals(3, summary.get("tableCnt").asInt());
    Assert.assertEquals(1, summary.get("catalogCnt").asInt());

    long listedSize = 0;
    for (JsonNode row : get("/api/ams/v1/tables").result().get("list")) {
      if (!"NOT_DETERMINED".equals(row.get("healthStatus").asText())) {
        listedSize += row.get("dataSize").asLong();
      }
    }
    Assert.assertEquals(
        "tableTotalSize = Σ dataSize of the checked tables",
        listedSize,
        summary.get("tableTotalSize").asLong());
  }

  @Test
  public void filtersByCatalog() {
    append(createTable("demo", "one", false, SMALL_TARGET), 0, 1, 10);
    check("demo", "one");

    JsonNode same = get("/api/ams/v1/overview/summary?catalog=" + CATALOG).result();
    Assert.assertEquals(1, same.get("catalogCnt").asInt());
    Assert.assertEquals(1, same.get("tableCnt").asInt());
    Assert.assertEquals(1, same.get("health").get("healthy").asInt());

    JsonNode none = get("/api/ams/v1/overview/summary?catalog=nope").result();
    Assert.assertEquals(0, none.get("catalogCnt").asInt());
    Assert.assertEquals(0, none.get("tableCnt").asInt());
    Assert.assertEquals(0, none.get("tableTotalSize").asLong());
    JsonNode health = none.get("health");
    Assert.assertEquals(0, health.get("healthy").asInt() + health.get("warning").asInt());
    Assert.assertEquals(0, health.get("critical").asInt() + health.get("optimizingOff").asInt());
    Assert.assertTrue("no check, no checkedAt", health.get("checkedAt").isNull());
  }

  @Test
  public void checkedAtMovesWhenNothingChanged() throws InterruptedException {
    append(createTable("demo", "quiet", false, SMALL_TARGET), 0, 1, 10);
    long first = check("demo", "quiet").getCheckedAt();
    Thread.sleep(20);
    // the scheduled check of a table with no new commit
    long second = check("demo", "quiet", false).getCheckedAt();
    Assert.assertTrue("checkedAt moves on a check with nothing new", second > first);
    Assert.assertEquals(
        second,
        get("/api/ams/v1/overview/summary").result().get("health").get("checkedAt").asLong());
  }
}

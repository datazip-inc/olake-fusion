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

import static org.mockito.Mockito.when;

import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.table.HealthApiTestBase;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.Table;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

/** API 2: GET /tables, every table across catalogs with its health. */
public class TestTableListApi extends HealthApiTestBase {

  /**
   * demo.healthy (100, HEALTHY), demo.deletes (CRITICAL, equality deletes, optimizing off),
   * shop.customers (written by OLake, cleanup on, HEALTHY), shop.unchecked (not checked yet).
   */
  @Before
  public void tables() throws IOException {
    append(createTable("demo", "healthy", false, SMALL_TARGET), 0, 3, 20);

    Map<String, String> off = new HashMap<>(SMALL_TARGET);
    off.put("self-optimizing.enabled", "false");
    Table deletes = createTable("demo", "deletes", false, off);
    append(deletes, 0, 1, 50);
    equalityDeletes(deletes, IntStream.range(0, 10).toArray());

    Map<String, String> olake = new HashMap<>(SMALL_TARGET);
    olake.put("olake_2pc", "{}");
    olake.put("snapshot-expire.trigger.cron", "0 0 * * *");
    append(createTable("shop", "customers", false, olake), 0, 1, 10);

    append(createTable("shop", "unchecked"), 0, 1, 10);

    check("demo", "healthy");
    check("demo", "deletes");
    check("shop", "customers");
  }

  @Test
  public void defaultsSortByScoreWithUncheckedLast() {
    JsonNode result = get("/api/ams/v1/tables").result();
    Assert.assertEquals(4, result.get("total").asInt());
    JsonNode list = result.get("list");
    Assert.assertEquals(
        List.of("demo.deletes", "demo.healthy", "shop.customers", "shop.unchecked"),
        tableNames(list));
    for (JsonNode row : list) {
      Assert.assertEquals(CATALOG, row.get("catalog").asText());
      Assert.assertEquals("lastRuns has the four jobs", JOBS, fieldNames(row.get("lastRuns")));
      Assert.assertFalse("problems only with include=problems", row.has("problems"));
    }
    JsonNode unchecked = list.get(3);
    Assert.assertTrue(unchecked.get("healthScore").isNull());
    Assert.assertEquals("NOT_DETERMINED", unchecked.get("healthStatus").asText());
    JsonNode deletes = list.get(0);
    Assert.assertEquals("CRITICAL", deletes.get("healthStatus").asText());
    Assert.assertFalse(deletes.get("optimizingEnabled").asBoolean());
    Assert.assertEquals(100, list.get(1).get("healthScore").asInt());
    Assert.assertEquals("HEALTHY", list.get(1).get("healthStatus").asText());
  }

  @Test
  public void actionRequiredCardAsInTheSpec() {
    JsonNode result =
        get("/api/ams/v1/tables?status=CRITICAL,WARNING&sort=healthScore&order=asc"
                + "&include=problems&page=1&pageSize=5")
            .result();
    Assert.assertEquals(1, result.get("total").asInt());
    JsonNode row = result.get("list").get(0);
    Assert.assertEquals("deletes", row.get("table").asText());
    List<String> problems = new ArrayList<>();
    row.get("problems")
        .forEach(p -> problems.add(p.get("check").asText() + " " + p.get("status").asText()));
    Assert.assertEquals(List.of("EQUALITY_DELETES CRITICAL"), problems);
  }

  @Test
  public void filters() {
    Assert.assertEquals(
        List.of("demo.healthy", "shop.customers"),
        tableNames(get("/api/ams/v1/tables?status=HEALTHY").result().get("list")));
    Assert.assertEquals(
        List.of("demo.healthy"),
        tableNames(get("/api/ams/v1/tables?search=HEALTH").result().get("list")));
    Assert.assertEquals(
        Set.of("shop.customers", "shop.unchecked"),
        Set.copyOf(tableNames(get("/api/ams/v1/tables?search=shop.").result().get("list"))));
    Assert.assertEquals(
        List.of("demo.deletes"),
        tableNames(get("/api/ams/v1/tables?optimizing=false").result().get("list")));
    Assert.assertEquals(3, get("/api/ams/v1/tables?optimizing=true").result().get("total").asInt());

    JsonNode olake = get("/api/ams/v1/tables?source=olake").result().get("list");
    Assert.assertEquals(List.of("shop.customers"), tableNames(olake));
    Assert.assertTrue(
        "olake_2pc makes it olakeCreated", olake.get(0).get("olakeCreated").asBoolean());
    Assert.assertTrue("snapshot expiry cron set", olake.get(0).get("cleanupEnabled").asBoolean());
    Assert.assertEquals(3, get("/api/ams/v1/tables?source=external").result().get("total").asInt());

    Assert.assertEquals(
        4, get("/api/ams/v1/tables?catalog=" + CATALOG + ",nope").result().get("total").asInt());
    Assert.assertEquals(0, get("/api/ams/v1/tables?catalog=nope").result().get("total").asInt());

    Assert.assertEquals(
        Set.of("shop.customers", "shop.unchecked"),
        Set.copyOf(tableNames(get("/api/ams/v1/tables?db=shop").result().get("list"))));
    Assert.assertEquals(
        4, get("/api/ams/v1/tables?db=demo,shop,nope").result().get("total").asInt());
    Assert.assertEquals(
        List.of("demo.deletes"),
        tableNames(
            get("/api/ams/v1/tables?catalog=" + CATALOG + "&db=demo&optimizing=false")
                .result()
                .get("list")));
    Assert.assertEquals(0, get("/api/ams/v1/tables?db=nope").result().get("total").asInt());
  }

  @Test
  public void sortsAndPages() {
    JsonNode bySize = get("/api/ams/v1/tables?sort=dataSize&order=desc").result().get("list");
    long previous = Long.MAX_VALUE;
    for (JsonNode row : bySize) {
      long size = row.get("dataSize").asLong();
      Assert.assertTrue("dataSize descending", size <= previous);
      previous = size;
    }

    List<String> all = tableNames(get("/api/ams/v1/tables").result().get("list"));
    JsonNode page2 = get("/api/ams/v1/tables?page=2&pageSize=2").result();
    Assert.assertEquals("total stays the full count", 4, page2.get("total").asInt());
    Assert.assertEquals(all.subList(2, 4), tableNames(page2.get("list")));
    Assert.assertEquals(0, get("/api/ams/v1/tables?page=3&pageSize=2").result().get("list").size());
  }

  @Test
  public void lastRunsShowTheLatestRunPerJob() {
    long processId = insertRun("demo", "healthy", "MINOR", ProcessStatus.SUCCESS, Map.of());
    JsonNode row =
        get("/api/ams/v1/tables?search=demo.healthy").result().get("list").get(0).get("lastRuns");
    JsonNode minor = row.get("minor");
    Assert.assertEquals("SUCCESS", minor.get("status").asText());
    Assert.assertEquals(
        "processId is a string", String.valueOf(processId), minor.get("processId").asText());
    Assert.assertTrue(minor.get("processId").isTextual());
    Assert.assertTrue(minor.get("finishTime").asLong() > 0);
    Assert.assertEquals(Set.of("status", "finishTime", "processId"), Set.copyOf(fieldNames(minor)));
    Assert.assertTrue(row.get("major").isNull());
    Assert.assertTrue(row.get("full").isNull());
    Assert.assertTrue(row.get("expiry").isNull());
  }

  @Test
  public void tableServiceNotRunningIs503() {
    // not leader yet, a follower, or stopping: no tables to list, which is not "no tables"
    when(ams.getTableService()).thenReturn(null);
    for (Response response :
        List.of(get("/api/ams/v1/tables"), get(tablePath("demo", "healthy") + "/health-history"))) {
      Assert.assertEquals("HTTP status: " + response.body, 503, response.status);
      Assert.assertEquals(503, response.body.path("code").asInt());
      Assert.assertTrue(response.body.path("message").asText().contains("not available"));
    }
  }

  @Test
  public void invalidParametersAre400() {
    for (String query :
        List.of(
            "status=BAD",
            "status=NOT_DETERMINED",
            "sort=name",
            "order=up",
            "source=x",
            "include=x",
            "page=0",
            "pageSize=0",
            "pageSize=501")) {
      get("/api/ams/v1/tables?" + query).assertError(400);
    }
  }
}

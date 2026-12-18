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
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.Table;
import org.junit.Assert;
import org.junit.Test;

/** API 6: POST …/{table}/refresh returns the table's /details after refreshing it. */
public class TestTableRefreshApi extends HealthApiTestBase {

  private static final String EVENTS = tablePath("demo", "events");

  @Test
  public void refreshChecksANewCommitAndReturnsTheDetails() {
    Table table = createTable("demo", "events", false, SMALL_TARGET);
    append(table, 0, 1, 10);
    check("demo", "events");
    append(table, 10, 1, 10);

    long before = System.currentTimeMillis();
    JsonNode refreshed = post(EVENTS + "/refresh").result();
    JsonNode health = refreshed.get("health");
    assertHealthRules(health);
    Assert.assertEquals(
        "the new commit is checked",
        String.valueOf(load("demo", "events").currentSnapshot().snapshotId()),
        health.get("snapshotId").asText());
    Assert.assertTrue(health.get("checkedAt").asLong() >= before);
    Assert.assertEquals(2, health.get("table").get("dataFiles").asLong());

    JsonNode details = get(EVENTS + "/details").result();
    Assert.assertEquals("the same object as /details", fieldNames(details), fieldNames(refreshed));
    Assert.assertEquals(details.get("health"), health);
    Assert.assertEquals(details.get("schema"), refreshed.get("schema"));
    Assert.assertEquals(details.get("properties"), refreshed.get("properties"));
  }

  @Test
  public void refreshWithoutANewCommitMovesCheckedAt() throws InterruptedException {
    append(createTable("demo", "quiet", false, SMALL_TARGET), 0, 1, 10);
    long first = check("demo", "quiet").getCheckedAt();
    Thread.sleep(20);
    JsonNode health = post(tablePath("demo", "quiet") + "/refresh").result().get("health");
    Assert.assertTrue(health.get("checkedAt").asLong() > first);
  }

  @Test
  public void firstRefreshOfANewTable() {
    append(createTable("demo", "new", false, SMALL_TARGET), 0, 1, 10);
    JsonNode result = post(tablePath("demo", "new") + "/refresh").result();
    Assert.assertEquals("HEALTHY", result.get("health").get("status").asText());
  }

  @Test
  public void refreshShowsANewSettingAtOnce() {
    Table table = createTable("demo", "events", false, SMALL_TARGET);
    append(table, 0, 1, 10);
    String row = "/api/ams/v1/tables?search=demo.events";
    Assert.assertTrue(get(row).result().get("list").get(0).get("optimizingEnabled").asBoolean());

    // as OLake-UI saves a setting: the table's properties change, Fusion is not told
    table
        .updateProperties()
        .set("self-optimizing.enabled", "false")
        .set("snapshot-expire.enabled", "true")
        .commit();
    Assert.assertTrue(
        "not refreshed yet",
        get(row).result().get("list").get(0).get("optimizingEnabled").asBoolean());

    JsonNode refreshed = post(EVENTS + "/refresh").result();
    Assert.assertEquals(
        "false", refreshed.get("properties").get("self-optimizing.enabled").asText());
    JsonNode after = get(row).result().get("list").get(0);
    Assert.assertFalse(after.get("optimizingEnabled").asBoolean());
    Assert.assertTrue(after.get("cleanupEnabled").asBoolean());
  }

  @Test
  public void unknownTableIs404() {
    post(tablePath("demo", "nope") + "/refresh").assertError(404);
  }
}

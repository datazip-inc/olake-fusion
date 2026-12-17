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

import io.olake.fusion.server.dashboard.utils.HealthInfoUtil;
import io.olake.fusion.server.table.HealthApiTestBase;
import io.olake.fusion.table.TableHealth;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** API 3: the health section and schema field ids of GET …/{table}/details. */
public class TestTableHealthApi extends HealthApiTestBase {

  private static JsonNode check(JsonNode health, String name) {
    for (JsonNode check : health.get("checks")) {
      if (name.equals(check.get("check").asText())) {
        return check;
      }
    }
    throw new AssertionError("no check " + name);
  }

  @Test
  public void healthOfATableWithSmallFilesAndDeletes() throws IOException {
    // three tiny files: small files at Fusion's default 128 MB target size
    Table table = createTable("shop", "orders");
    List<DataFile> files = append(table, 0, 3, 100);
    equalityDeletes(table, 0, 1, 2);
    positionDeletes(table, files.get(1), List.of(0L, 1L, 2L, 3L));
    TableHealth stored = check("shop", "orders");

    JsonNode details = get(tablePath("shop", "orders") + "/details").result();
    JsonNode health = details.get("health");
    assertHealthRules(health);
    Assert.assertEquals(stored.getScore(), health.get("score").asInt());
    Assert.assertEquals(stored.getCheckedAt(), health.get("checkedAt").asLong());
    Assert.assertEquals(
        String.valueOf(table.currentSnapshot().snapshotId()), health.get("snapshotId").asText());

    Assert.assertEquals(HealthInfoUtil.statusReason(stored), health.get("reason").asText());
    Assert.assertEquals(
        "small files add the most: a Lite run", "MINOR", health.get("suggestedRun").asText());

    JsonNode smallFiles = check(health, "SMALL_FILES");
    // three tiny files in one partition: all of them can be merged
    Assert.assertEquals(1.0, smallFiles.get("value").asDouble(), 0.0001);
    Assert.assertEquals("CRITICAL", smallFiles.get("status").asText());
    Assert.assertTrue(
        smallFiles.get("reason").asText(),
        smallFiles
            .get("reason")
            .asText()
            .startsWith("100% of data files are small files that can be merged (3 of 3"));
    Assert.assertEquals(0.01, check(health, "EQUALITY_DELETES").get("value").asDouble(), 0.0001);
    Assert.assertEquals(
        4 / 300.0, check(health, "POSITION_DELETES").get("value").asDouble(), 0.0001);
    Assert.assertEquals("OK", check(health, "SNAPSHOT_BUILDUP").get("status").asText());

    JsonNode metrics = health.get("table");
    Assert.assertEquals(3, metrics.get("dataFiles").asLong());
    Assert.assertEquals(3, metrics.get("smallFiles").asLong());
    Assert.assertEquals(1, metrics.get("equalityDeleteFiles").asLong());
    Assert.assertEquals(1, metrics.get("positionDeleteFiles").asLong());
    Assert.assertEquals(
        files.stream().mapToLong(DataFile::fileSizeInBytes).sum(),
        metrics.get("dataSize").asLong());
  }

  @Test
  public void oldClientsStillGetHealthScoreAndTheTableList() {
    append(createTable("demo", "legacy", false, SMALL_TARGET), 0, 2, 20);
    JsonNode summary = get(tablePath("demo", "legacy") + "/details").result().get("tableSummary");
    Assert.assertEquals("not checked yet", -1, summary.get("healthScore").asInt());

    TableHealth stored = check("demo", "legacy");
    summary = get(tablePath("demo", "legacy") + "/details").result().get("tableSummary");
    Assert.assertEquals(stored.getScore(), summary.get("healthScore").asInt());

    JsonNode tables = get("/api/ams/v1/catalogs/" + CATALOG + "/databases/demo/tables").result();
    Assert.assertEquals("legacy", tables.get(0).get("name").asText());
    Assert.assertEquals("ICEBERG", tables.get(0).get("type").asText());
  }

  @Test
  public void aCleanTableScores100() {
    append(createTable("demo", "clean", false, SMALL_TARGET), 0, 2, 20);
    check("demo", "clean");
    JsonNode health = get(tablePath("demo", "clean") + "/details").result().get("health");
    assertHealthRules(health);
    Assert.assertEquals(100, health.get("score").asInt());
    Assert.assertEquals("HEALTHY", health.get("status").asText());
    Assert.assertEquals(
        "Score 100 is 80 or more. No problems found.", health.get("reason").asText());
    Assert.assertTrue("no problem, no run", health.get("suggestedRun").isNull());
    for (JsonNode check : health.get("checks")) {
      Assert.assertEquals(check.get("check").asText(), "OK", check.get("status").asText());
      Assert.assertEquals(0, check.get("addedLatency").asDouble(), 0);
    }
  }

  @Test
  public void optimizingOffStillHasHealth() {
    Map<String, String> off = new HashMap<>(SMALL_TARGET);
    off.put("self-optimizing.enabled", "false");
    append(createTable("demo", "off", false, off), 0, 1, 10);
    check("demo", "off");
    JsonNode health = get(tablePath("demo", "off") + "/details").result().get("health");
    assertHealthRules(health);
    Assert.assertEquals("HEALTHY", health.get("status").asText());
  }

  @Test
  public void notCheckedYet() {
    append(createTable("demo", "new"), 0, 1, 10);
    JsonNode health = get(tablePath("demo", "new") + "/details").result().get("health");
    Assert.assertTrue(health.get("score").isNull());
    Assert.assertEquals("NOT_DETERMINED", health.get("status").asText());
    Assert.assertEquals("Not checked yet.", health.get("reason").asText());
    Assert.assertTrue(health.get("suggestedRun").isNull());
    Assert.assertEquals(0, health.get("checks").size());
    Assert.assertTrue(health.get("table").isNull());
    Assert.assertTrue(health.get("checkedAt").isNull());
  }

  @Test
  public void checkedAtMovesWithoutANewHistoryPoint() throws InterruptedException {
    append(createTable("demo", "quiet", false, SMALL_TARGET), 0, 1, 10);
    TableHealth first = check("demo", "quiet");
    int points = get(tablePath("demo", "quiet") + "/health-history").result().get("points").size();
    Thread.sleep(20);

    // the scheduled check with no new commit
    check("demo", "quiet", false);
    JsonNode health = get(tablePath("demo", "quiet") + "/details").result().get("health");
    Assert.assertTrue("checkedAt moved", health.get("checkedAt").asLong() > first.getCheckedAt());
    Assert.assertEquals(first.getScore(), health.get("score").asInt());
    Assert.assertEquals(String.valueOf(first.getSnapshotId()), health.get("snapshotId").asText());
    Assert.assertEquals(
        "no new history point",
        points,
        get(tablePath("demo", "quiet") + "/health-history").result().get("points").size());
  }

  @Test
  public void schemaHasIcebergFieldIds() {
    Table table = createTable("demo", "events");
    JsonNode schema = get(tablePath("demo", "events") + "/details").result().get("schema");
    Assert.assertEquals(table.schema().columns().size(), schema.size());
    for (JsonNode column : schema) {
      Assert.assertEquals(
          column.get("field").asText(),
          table.schema().findField(column.get("field").asText()).fieldId(),
          column.get("fieldId").asInt());
    }
  }
}

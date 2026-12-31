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

import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.health.RunHealthSummary;
import io.olake.fusion.server.table.HealthApiTestBase;
import io.olake.fusion.table.TableHealth;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** API 4: GET …/{table}/health-history. */
public class TestHealthHistoryApi extends HealthApiTestBase {

  private static final String EVENTS = tablePath("demo", "events");

  /** Four tiny files, checked; then a Lite run merges them into one, checked again. */
  private long ingestThenCompact() {
    Table table = createTable("demo", "events");
    List<DataFile> files = append(table, 0, 4, 25);
    TableHealth before = check("demo", "events");
    rewrite(table, files, 0, 100);
    long committed = load("demo", "events").currentSnapshot().snapshotId();
    long processId =
        insertRun(
            "demo",
            "events",
            "MINOR",
            ProcessStatus.SUCCESS,
            Map.of(
                RunHealthSummary.HEALTH_BEFORE, RunHealthSummary.encode(before),
                RunHealthSummary.COMMITTED_SNAPSHOT, String.valueOf(committed)));
    check("demo", "events");
    return processId;
  }

  @Test
  public void onePointPerCheckWithTheRunThatCommittedIt() {
    long processId = ingestThenCompact();
    JsonNode result = get(EVENTS + "/health-history?days=1").result();

    JsonNode rules = result.get("rules");
    List<String> ruleNames = new ArrayList<>(List.of("SCORE"));
    ruleNames.addAll(CHECKS);
    Assert.assertEquals("the score's limits, then the checks'", ruleNames, fieldNames(rules));
    Assert.assertEquals(80, rules.get("SCORE").get("warningLimit").asDouble(), 0);
    Assert.assertEquals(50, rules.get("SCORE").get("criticalLimit").asDouble(), 0);
    CHECKS.forEach(check -> assertLimits(check, rules.get(check)));
    Assert.assertEquals(0, result.get("failedRuns").asInt());

    JsonNode points = result.get("points");
    Assert.assertEquals("one point per checked snapshot", 2, points.size());
    JsonNode ingest = points.get(0);
    JsonNode compact = points.get(1);
    Assert.assertTrue("oldest first", ingest.get("ts").asLong() <= compact.get("ts").asLong());
    for (JsonNode point : points) {
      Assert.assertTrue(point.get("snapshotId").isTextual());
      Assert.assertEquals(CHECKS, fieldNames(point.get("checks")));
      Assert.assertFalse("no file or record counts", point.has("records"));
      Assert.assertFalse(point.has("addedFiles") || point.has("deletedFiles"));
    }

    Assert.assertEquals("append", ingest.get("operation").asText());
    Assert.assertEquals("EXTERNAL", ingest.get("producer").asText());
    Assert.assertTrue(ingest.get("run").isNull());

    Assert.assertEquals("replace", compact.get("operation").asText());
    Assert.assertEquals("FUSION", compact.get("producer").asText());
    Assert.assertEquals(
        String.valueOf(load("demo", "events").currentSnapshot().snapshotId()),
        compact.get("snapshotId").asText());
    JsonNode run = compact.get("run");
    Assert.assertEquals(String.valueOf(processId), run.get("processId").asText());
    Assert.assertEquals("MINOR", run.get("type").asText());
    Assert.assertEquals(4, run.get("before").get("dataFiles").asLong());
    Assert.assertEquals(4, run.get("before").get("smallFiles").asLong());
    Assert.assertEquals(1, run.get("after").get("dataFiles").asLong());
    Assert.assertEquals(0, run.get("after").get("smallFiles").asLong());
  }

  @Test
  public void producerSaysWhoWroteTheSnapshotHereAndInTheSnapshotsList() {
    // 4 appends, then a compaction
    ingestThenCompact();
    Assert.assertEquals(
        List.of("FUSION", "EXTERNAL", "EXTERNAL", "EXTERNAL", "EXTERNAL"),
        producers(EVENTS + "/snapshots"));
    Assert.assertEquals(List.of("FUSION"), producers(EVENTS + "/snapshots?operation=optimizing"));
    Assert.assertEquals(
        List.of("EXTERNAL", "EXTERNAL", "EXTERNAL", "EXTERNAL"),
        producers(EVENTS + "/snapshots?operation=non-optimizing"));

    append(createTable("shop", "customers", false, Map.of("olake_2pc", "{}")), 0, 1, 10);
    check("shop", "customers");
    String customers = tablePath("shop", "customers");
    Assert.assertEquals(List.of("OLAKE_GO"), producers(customers + "/snapshots"));
    JsonNode points = get(customers + "/health-history").result().get("points");
    Assert.assertEquals("OLAKE_GO", points.get(0).get("producer").asText());
  }

  private List<String> producers(String path) {
    List<String> producers = new ArrayList<>();
    get(path).result().get("list").forEach(s -> producers.add(s.get("producer").asText()));
    return producers;
  }

  @Test
  public void everySnapshotBetweenTwoChecksGetsAPoint() {
    Table table = createTable("demo", "events");
    append(table, 0, 1, 10);
    check("demo", "events");
    append(table, 100, 4, 10); // one commit per file
    TableHealth latest = check("demo", "events", false);

    List<String> points = new ArrayList<>();
    get(EVENTS + "/health-history")
        .result()
        .get("points")
        .forEach(p -> points.add(p.get("snapshotId").asText()));
    List<String> commits = new ArrayList<>();
    load("demo", "events").snapshots().forEach(s -> commits.add(String.valueOf(s.snapshotId())));
    Assert.assertEquals(5, points.size());
    Assert.assertEquals("a point for every commit, oldest first", commits, points);

    JsonNode health = get(EVENTS + "/details").result().get("health");
    Assert.assertEquals("the latest", commits.get(4), health.get("snapshotId").asText());
    Assert.assertEquals(latest.score(), health.get("score").asInt());
    Assert.assertEquals(5, health.get("table").get("dataFiles").asLong());

    // the next check carries on from the last of them
    append(table, 1000, 1, 10);
    TableHealth next = check("demo", "events", false);
    Assert.assertEquals("no full scan", latest.lastFullScanAt(), next.lastFullScanAt());
    Assert.assertEquals(6, next.counts().getDataFiles());
  }

  @Test
  public void checkingTheSameSnapshotAgainAddsNoPoint() {
    append(createTable("demo", "events"), 0, 2, 10);
    check("demo", "events");
    check("demo", "events");
    check("demo", "events", false);
    Assert.assertEquals(1, get(EVENTS + "/health-history").result().get("points").size());
  }

  @Test
  public void failedRunsAreCountedAndHaveNoPoint() {
    append(createTable("demo", "events"), 0, 1, 10);
    check("demo", "events");
    insertRun("demo", "events", "MINOR", ProcessStatus.FAILED, Map.of());
    insertRun("demo", "events", "MAJOR", ProcessStatus.FAILED, Map.of());
    JsonNode result = get(EVENTS + "/health-history?days=3").result();
    Assert.assertEquals(2, result.get("failedRuns").asInt());
    Assert.assertEquals(1, result.get("points").size());
  }

  @Test
  public void daysAndUnknownTable() {
    append(createTable("demo", "events"), 0, 1, 10);
    check("demo", "events");
    for (String days : List.of("1", "3", "7")) {
      Assert.assertEquals(
          1, get(EVENTS + "/health-history?days=" + days).result().get("points").size());
    }
    get(EVENTS + "/health-history?days=2").assertError(400);
    get(EVENTS + "/health-history?days=30").assertError(400);
    get(EVENTS + "/health-history?days=x").assertError(400);
    get(EVENTS + "/health-history?days=1.5").assertError(400);
    get(tablePath("demo", "nope") + "/health-history").assertError(404);
  }
}

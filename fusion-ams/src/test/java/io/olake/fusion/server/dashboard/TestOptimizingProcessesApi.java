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
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** API 5: GET …/{table}/optimizing-processes, each run with health before and after. */
public class TestOptimizingProcessesApi extends HealthApiTestBase {

  private static final String RUNS = tablePath("demo", "events") + "/optimizing-processes";

  private long lite;
  private long failed;
  private long expiry;

  /** A Lite run that merged four tiny files, a failed Medium run and a snapshot expiry. */
  @Before
  public void runs() {
    Table table = createTable("demo", "events");
    List<DataFile> files = append(table, 0, 4, 25);
    TableHealth before = check("demo", "events");
    rewrite(table, files, 0, 100);
    long committed = load("demo", "events").currentSnapshot().snapshotId();
    lite =
        insertRun(
            "demo",
            "events",
            "MINOR",
            ProcessStatus.SUCCESS,
            Map.of(
                "input-data-files",
                "4",
                RunHealthSummary.HEALTH_BEFORE,
                RunHealthSummary.encode(before),
                RunHealthSummary.COMMITTED_SNAPSHOT,
                String.valueOf(committed)));
    // the check after the commit fills in health-after
    check("demo", "events");
    failed = insertRun("demo", "events", "MAJOR", ProcessStatus.FAILED, Map.of());
    expiry =
        insertRun(
            "demo",
            "events",
            "EXPIRY",
            ProcessStatus.SUCCESS,
            Map.of("snapshotsBefore", "3", "snapshotsRetained", "1", "snapshotsExpired", "2"));
  }

  private static JsonNode row(JsonNode list, long processId) {
    for (JsonNode row : list) {
      if (String.valueOf(processId).equals(row.get("processId").asText())) {
        return row;
      }
    }
    throw new AssertionError("no run " + processId + " in " + list);
  }

  @Test
  public void runsHaveHealthBeforeAndAfter() {
    JsonNode result = get(RUNS + "?days=7&page=1&pageSize=4").result();
    Assert.assertEquals(3, result.get("total").asInt());
    JsonNode list = result.get("list");

    JsonNode run = row(list, lite);
    Assert.assertEquals("MINOR", run.get("optimizingType").asText());
    Assert.assertEquals("SUCCESS", run.get("status").asText());
    JsonNode before = run.get("before");
    JsonNode after = run.get("after");
    Assert.assertEquals(4, before.get("dataFiles").asLong());
    Assert.assertEquals(4, before.get("smallFiles").asLong());
    Assert.assertEquals(1, after.get("dataFiles").asLong());
    Assert.assertEquals(1, after.get("smallFiles").asLong());
    Assert.assertEquals("records unchanged", before.get("records"), after.get("records"));
    Assert.assertEquals(
        String.valueOf(load("demo", "events").currentSnapshot().snapshotId()),
        after.get("snapshotId").asText());
    Assert.assertTrue(after.get("score").isInt());
    Assert.assertEquals(
        "the health keys are not repeated in summary",
        Set.of("input-data-files"),
        Set.copyOf(fieldNames(run.get("summary"))));

    JsonNode failedRun = row(list, failed);
    Assert.assertTrue(failedRun.get("before").isNull());
    Assert.assertTrue(failedRun.get("after").isNull());

    JsonNode expiryRun = row(list, expiry);
    Assert.assertEquals("EXPIRY", expiryRun.get("optimizingType").asText());
    Assert.assertEquals("2", expiryRun.get("summary").get("snapshotsExpired").asText());
    Assert.assertTrue(expiryRun.get("before").isNull());
  }

  @Test
  public void filtersByType() {
    JsonNode minor = get(RUNS + "?type=MINOR&days=7").result();
    Assert.assertEquals(1, minor.get("total").asInt());
    Assert.assertEquals(String.valueOf(lite), minor.get("list").get(0).get("processId").asText());
    Assert.assertEquals(2, get(RUNS + "?type=MINOR,MAJOR&days=7").result().get("total").asInt());
  }

  @Test
  public void oneRunByProcessId() {
    JsonNode result = get(RUNS + "?processId=" + lite).result();
    Assert.assertEquals(1, result.get("total").asInt());
    Assert.assertEquals(String.valueOf(lite), result.get("list").get(0).get("processId").asText());
    Assert.assertTrue(result.get("list").get(0).get("after").isObject());
  }

  @Test
  public void unknownProcessIdIs404() {
    // processId is a string in the spec: anything that is not a run of this table is unknown
    get(RUNS + "?processId=1").assertError(404);
    get(RUNS + "?processId=abc").assertError(404);
    get(RUNS + "?processId=99999999999999999999").assertError(404);
  }

  @Test
  public void invalidDaysIs400() {
    get(RUNS + "?days=x").assertError(400);
    get(RUNS + "?days=0").assertError(400);
    Assert.assertEquals(3, get(RUNS + "?days=1").result().get("total").asInt());
  }

  @Test
  public void pages() {
    JsonNode page = get(RUNS + "?page=2&pageSize=2").result();
    Assert.assertEquals(3, page.get("total").asInt());
    Assert.assertEquals(1, page.get("list").size());
  }

  @Test
  public void anotherWriterCommittingFirstStillFillsHealthAfter() {
    Table table = createTable("demo", "busy");
    List<DataFile> files = append(table, 0, 4, 25);
    check("demo", "busy");
    rewrite(table, files, 0, 100);
    long committed = load("demo", "busy").currentSnapshot().snapshotId();
    long run =
        insertRun(
            "demo",
            "busy",
            "MINOR",
            ProcessStatus.SUCCESS,
            Map.of(RunHealthSummary.COMMITTED_SNAPSHOT, String.valueOf(committed)));
    // another writer commits between the run and the check after it
    append(load("demo", "busy"), 1000, 1, 10);
    check("demo", "busy");

    JsonNode list =
        get(tablePath("demo", "busy") + "/optimizing-processes?days=7&page=1&pageSize=10")
            .result()
            .get("list");
    Assert.assertEquals(
        String.valueOf(load("demo", "busy").currentSnapshot().snapshotId()),
        row(list, run).get("after").get("snapshotId").asText());
  }
}

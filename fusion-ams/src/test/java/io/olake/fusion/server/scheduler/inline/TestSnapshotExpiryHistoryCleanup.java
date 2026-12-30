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

package io.olake.fusion.server.scheduler.inline;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.TableFormat;
import io.olake.fusion.TableRuntime;
import io.olake.fusion.server.health.HealthStore;
import io.olake.fusion.server.persistence.SnapshotExpiryTestBase;
import io.olake.fusion.server.table.TableService;
import io.olake.fusion.server.utils.SnowflakeIdGenerator;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** {@link OptimizingExpiringExecutor} also cleans {@code snapshot_expiry_process}, by count. */
public class TestSnapshotExpiryHistoryCleanup extends SnapshotExpiryTestBase {

  private static final long TABLE_ID = 7L;

  @Test
  public void historyCleanupKeepsTheNewestRunsWhateverTheirAge() throws Exception {
    long now = System.currentTimeMillis();
    long[] runIds = new long[4];
    // 40, 30, 8 and 1 days old: before, all but the last went after 7 days
    long[] ages = {40, 30, 8, 1};
    for (int i = 0; i < ages.length; i++) {
      long created = now - TimeUnit.DAYS.toMillis(ages[i]);
      runIds[i] = SnowflakeIdGenerator.getMinSnowflakeId(created);
      insertRun(runIds[i], TABLE_ID, "SUCCESS", 0, created, null, "{}");
    }
    insertRun(
        SnowflakeIdGenerator.getMinSnowflakeId(now - TimeUnit.DAYS.toMillis(50)),
        TABLE_ID + 1,
        "SUCCESS",
        0,
        now - TimeUnit.DAYS.toMillis(50),
        null,
        "{}");
    TableService tableService = mock(TableService.class);
    when(tableService.contains(any())).thenReturn(true);

    // keeps 3 per table: only the oldest run of the table goes
    new OptimizingExpiringExecutor(tableService, 1, 3, new HealthStore()).execute(table(TABLE_ID));
    List<Map<String, Object>> runs = runs(TABLE_ID);
    Assert.assertEquals(3, runs.size());
    Assert.assertTrue(
        runs.stream().noneMatch(r -> ((Number) r.get("process_id")).longValue() == runIds[0]));

    // with the real limit, old runs are kept
    new OptimizingExpiringExecutor(tableService, 1, new HealthStore()).execute(table(TABLE_ID));
    Assert.assertEquals(3, runs(TABLE_ID).size());
    Assert.assertEquals("another table is not touched", 1, runs(TABLE_ID + 1).size());
  }

  private static TableRuntime table(long id) {
    TableRuntime table = mock(TableRuntime.class);
    when(table.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(id, "catalog", "db", "t", TableFormat.ICEBERG));
    return table;
  }
}

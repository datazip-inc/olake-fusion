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
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** API 7: the whole-table file list. */
public class TestTableFilesApi extends HealthApiTestBase {

  private static List<Long> sizes(JsonNode list) {
    List<Long> sizes = new ArrayList<>();
    list.forEach(file -> sizes.add(file.get("fileSize").asLong()));
    return sizes;
  }

  @Test
  public void filesOfTheWholeTableWithDeletes() throws IOException {
    Table table = createTable("demo", "events");
    List<DataFile> files = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      // files of different sizes
      files.addAll(append(table, i * 1000, 1, 10 * (i + 1)));
    }
    equalityDeletes(table, 0, 1);
    positionDeletes(table, files.get(3), List.of(0L, 1L));

    JsonNode desc =
        get(tablePath("demo", "events")
                + "/partitions/all/files?sort=fileSize&order=desc&page=1&pageSize=10")
            .result();
    Assert.assertEquals("data + equality + position delete files", 6, desc.get("total").asInt());
    List<Long> sizes = sizes(desc.get("list"));
    List<Long> sorted = new ArrayList<>(sizes);
    sorted.sort((a, b) -> Long.compare(b, a));
    Assert.assertEquals("largest first", sorted, sizes);
    for (JsonNode file : desc.get("list")) {
      Assert.assertTrue("records on every file", file.get("records").isIntegralNumber());
      Assert.assertEquals(0, file.get("specId").asInt());
    }
    long dataRecords = 0;
    for (JsonNode file : desc.get("list")) {
      if ("BASE_FILE".equals(file.get("fileType").asText())) {
        dataRecords += file.get("records").asLong();
      }
    }
    Assert.assertEquals(10 + 20 + 30 + 40, dataRecords);

    List<Long> asc =
        sizes(
            get(tablePath("demo", "events")
                    + "/partitions/all/files?sort=fileSize&order=asc&pageSize=10")
                .result()
                .get("list"));
    sorted.sort(Long::compare);
    Assert.assertEquals("smallest first", sorted, asc);

    JsonNode page =
        get(tablePath("demo", "events")
                + "/partitions/all/files?sort=fileSize&order=desc&page=2&pageSize=4")
            .result();
    Assert.assertEquals(6, page.get("total").asInt());
    Assert.assertEquals(sizes.subList(4, 6), sizes(page.get("list")));
  }

  @Test
  public void filesOfAPartitionedTable() {
    Table table = createTable("demo", "parts", true, Map.of());
    // ids spread over three days, so each append writes one file per partition
    append(table, 0, 2, 30);
    JsonNode all = get(tablePath("demo", "parts") + "/partitions/all/files?pageSize=50").result();
    Assert.assertEquals(6, all.get("total").asInt());
    List<String> partitions = new ArrayList<>();
    all.get("list").forEach(f -> partitions.add(f.get("partition").asText()));
    Assert.assertEquals(3, partitions.stream().distinct().count());
  }

  @Test
  public void invalidSortIs400() {
    createTable("demo", "events");
    String files = tablePath("demo", "events") + "/partitions/all/files?";
    get(files + "sort=path").assertError(400);
    get(files + "sort=fileSize&order=up").assertError(400);
  }
}

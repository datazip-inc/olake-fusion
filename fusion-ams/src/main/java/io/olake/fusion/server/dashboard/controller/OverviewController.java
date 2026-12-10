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

package io.olake.fusion.server.dashboard.controller;

import io.javalin.http.Context;
import io.olake.fusion.server.catalog.CatalogManager;
import io.olake.fusion.server.dashboard.OverviewManager;
import io.olake.fusion.server.dashboard.model.OverviewDataSizeItem;
import io.olake.fusion.server.dashboard.model.OverviewResourceUsageItem;
import io.olake.fusion.server.dashboard.model.OverviewSummary;
import io.olake.fusion.server.dashboard.model.OverviewTopTableItem;
import io.olake.fusion.server.dashboard.response.OkResponse;
import io.olake.fusion.server.health.HealthStatus;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.server.table.TableRuntimeProvider;
import io.olake.fusion.table.TableHealth;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

/** The controller that handles overview page requests. */
public class OverviewController {

  private final OverviewManager manager;
  private final TableRuntimeProvider tableRuntimeProvider;
  private final CatalogManager catalogManager;

  public OverviewController(
      OverviewManager manager,
      TableRuntimeProvider tableRuntimeProvider,
      CatalogManager catalogManager) {
    this.manager = manager;
    this.tableRuntimeProvider = tableRuntimeProvider;
    this.catalogManager = catalogManager;
  }

  public void getResourceUsageHistory(Context ctx) {
    String startTime = ctx.queryParam("startTime");
    Preconditions.checkArgument(StringUtils.isNumeric(startTime), "invalid startTime!");
    List<OverviewResourceUsageItem> resourceUsageHistory =
        manager.getResourceUsageHistory(Long.parseLong(startTime));
    ctx.json(OkResponse.of(resourceUsageHistory));
  }

  public void getDataSizeHistory(Context ctx) {
    String startTime = ctx.queryParam("startTime");
    Preconditions.checkArgument(StringUtils.isNumeric(startTime), "invalid startTime!");
    List<OverviewDataSizeItem> dataSizeHistory =
        manager.getDataSizeHistory(Long.parseLong(startTime));
    ctx.json(OkResponse.of(dataSizeHistory));
  }

  public void getTopTables(Context ctx) {
    String order = ctx.queryParam("order");
    String orderBy = ctx.queryParam("orderBy");
    Integer limit = ctx.queryParamAsClass("limit", Integer.class).getOrDefault(10);
    Preconditions.checkArgument(StringUtils.isNotBlank(order), "order can not be empty");
    Preconditions.checkArgument(StringUtils.isNotBlank(orderBy), "orderBy can not be empty");
    List<OverviewTopTableItem> top10Tables;
    boolean isAsc = "asc".equals(order);
    switch (orderBy) {
      case "tableSize":
        Comparator<OverviewTopTableItem> tableSizeComparator =
            Comparator.comparingLong(OverviewTopTableItem::getTableSize);
        top10Tables = getTopTables(isAsc, tableSizeComparator, limit);
        break;
      case "fileCount":
        Comparator<OverviewTopTableItem> fileCountComparator =
            Comparator.comparingLong(OverviewTopTableItem::getFileCount);
        top10Tables = getTopTables(isAsc, fileCountComparator, limit);
        break;
      case "healthScore":
        // If the table health score of the table has not been calculated,
        // it should be sorted at the end of the list
        Comparator<OverviewTopTableItem> healthScoreComparator =
            Comparator.comparingLong(
                item ->
                    item.getHealthScore() < 0
                        ? (isAsc ? Long.MAX_VALUE : Long.MIN_VALUE)
                        : item.getHealthScore());
        top10Tables = getTopTables(isAsc, healthScoreComparator, limit);
        break;
      default:
        throw new IllegalArgumentException("Invalid orderBy: " + orderBy);
    }
    ctx.json(OkResponse.of(top10Tables));
  }

  private List<OverviewTopTableItem> getTopTables(
      boolean asc, Comparator<OverviewTopTableItem> comparator, int limit) {
    return manager.getAllTopTableItem().stream()
        .sorted(
            asc
                ? comparator.thenComparing(OverviewTopTableItem::getTableName)
                : comparator.reversed().thenComparing(OverviewTopTableItem::getTableName))
        .limit(limit)
        .collect(Collectors.toList());
  }

  /**
   * Lake summary: catalog, table and size counts, optimizer resources, and tables per health tier.
   * With {@code catalog} (a comma list), every count covers only those catalogs.
   */
  public void getSummary(Context ctx) {
    Set<String> catalogs =
        Arrays.stream(StringUtils.defaultString(ctx.queryParam("catalog")).split(","))
            .map(String::trim)
            .filter(StringUtils::isNotEmpty)
            .collect(Collectors.toCollection(LinkedHashSet::new));
    List<DefaultTableRuntime> tables = tableRuntimeProvider.listIcebergRuntimes(catalogs);
    int catalogCount =
        catalogs.isEmpty()
            ? catalogManager.listCatalogMetas().size()
            : (int) catalogs.stream().filter(catalogManager::catalogExist).count();
    long totalDataSize = tables.stream().mapToLong(DefaultTableRuntime::getDataSize).sum();

    Map<String, Long> byStatus =
        tables.stream()
            .collect(
                Collectors.groupingBy(
                    t -> HealthStatus.of(t.getTableHealth()), Collectors.counting()));
    OptionalLong oldestCheck =
        tables.stream()
            .map(DefaultTableRuntime::getTableHealth)
            .filter(Objects::nonNull)
            .mapToLong(TableHealth::getCheckedAt)
            .min();
    OverviewSummary.Health health =
        new OverviewSummary.Health(
            byStatus.getOrDefault(HealthStatus.HEALTHY, 0L),
            byStatus.getOrDefault(HealthStatus.WARNING, 0L),
            byStatus.getOrDefault(HealthStatus.CRITICAL, 0L),
            tables.stream().filter(t -> !t.getOptimizingConfig().isEnabled()).count(),
            oldestCheck.isPresent() ? oldestCheck.getAsLong() : null);

    OverviewSummary overviewSummary =
        new OverviewSummary(
            catalogCount,
            tables.size(),
            totalDataSize,
            manager.getTotalCpu(),
            manager.getTotalMemory());
    overviewSummary.setHealth(health);
    ctx.json(OkResponse.of(overviewSummary));
  }

  public void getOptimizingStatus(Context ctx) {
    Map<String, Long> optimizingStatus = manager.getOptimizingStatus();
    List<ImmutableMap<String, ? extends Serializable>> optimizingStatusList =
        optimizingStatus.entrySet().stream()
            .map(status -> ImmutableMap.of("name", status.getKey(), "value", status.getValue()))
            .collect(Collectors.toList());
    ctx.json(OkResponse.of(optimizingStatusList));
  }
}

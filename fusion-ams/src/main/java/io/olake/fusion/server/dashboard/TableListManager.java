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

import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.server.dashboard.model.TableListItem;
import io.olake.fusion.server.dashboard.response.PageResult;
import io.olake.fusion.server.dashboard.utils.HealthInfoUtil;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.server.table.TableRuntimeProvider;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The tables list across catalogs: filters, sorts and pages the in-memory table runtimes, and adds
 * the last runs of the rows on the page with one query.
 */
public class TableListManager {
  private final TableRuntimeProvider tableRuntimeProvider;
  private final ServerTableDescriptor tableDescriptor;

  public TableListManager(
      TableRuntimeProvider tableRuntimeProvider, ServerTableDescriptor tableDescriptor) {
    this.tableRuntimeProvider = tableRuntimeProvider;
    this.tableDescriptor = tableDescriptor;
  }

  // a table with its sort keys, read once: a health check may change them during the sort
  private record Row(DefaultTableRuntime table, Integer score, long dataSize) {}

  /** One page of the tables matching the query, with the total over all pages. */
  public PageResult<TableListItem> listTables(Query query) {
    List<Row> tables =
        tableRuntimeProvider.listIcebergRuntimes(query.catalogs()).stream()
            .filter(table -> matches(table, query))
            .map(table -> new Row(table, score(table), table.getDataSize()))
            .sorted(order(query))
            .collect(Collectors.toList());
    List<DefaultTableRuntime> page =
        tables.stream()
            .skip((long) (query.page() - 1) * query.pageSize())
            .limit(query.pageSize())
            .map(Row::table)
            .collect(Collectors.toList());
    return PageResult.of(toItems(page, query.withProblems()), tables.size());
  }

  private static boolean matches(DefaultTableRuntime table, Query query) {
    ServerTableIdentifier id = table.getTableIdentifier();
    return (query.databases().isEmpty() || query.databases().contains(id.getDatabase()))
        && (query.search() == null || matchesSearch(id, query.search()))
        && (query.statuses().isEmpty()
            || query
                .statuses()
                .contains(TableListItem.healthStatus(table.store().getTableSummary())))
        && (query.optimizing() == null
            || query.optimizing() == table.getOptimizingConfig().isEnabled())
        && (query.olakeCreated() == null || query.olakeCreated() == table.isOlakeCreated());
  }

  private static boolean matchesSearch(ServerTableIdentifier id, String search) {
    String name = id.getDatabase() + "." + id.getTableName();
    return name.toLowerCase(Locale.ROOT).contains(search.toLowerCase(Locale.ROOT));
  }

  // tables not checked yet sort last in either order; ties by catalog.db.table
  private static Comparator<Row> order(Query query) {
    Comparator<Row> order;
    if (query.sortBySize()) {
      order = Comparator.comparingLong(Row::dataSize);
      order = query.descending() ? order.reversed() : order;
    } else {
      Comparator<Integer> byScore =
          query.descending() ? Comparator.reverseOrder() : Comparator.naturalOrder();
      order = Comparator.comparing(Row::score, Comparator.nullsLast(byScore));
    }
    return order
        .thenComparing(r -> r.table().getTableIdentifier().getCatalog())
        .thenComparing(r -> r.table().getTableIdentifier().getDatabase())
        .thenComparing(r -> r.table().getTableIdentifier().getTableName());
  }

  private static Integer score(DefaultTableRuntime table) {
    return table.getTableHealth() == null ? null : table.getTableHealth().getScore();
  }

  private List<TableListItem> toItems(List<DefaultTableRuntime> tables, boolean withProblems) {
    List<Long> ids =
        tables.stream().map(t -> t.getTableIdentifier().getId()).collect(Collectors.toList());
    Map<Long, Map<String, TableListItem.LastRun>> lastRuns = tableDescriptor.getLastRuns(ids);
    return tables.stream()
        .map(
            t ->
                new TableListItem(
                    t,
                    lastRuns.getOrDefault(t.getTableIdentifier().getId(), TableListItem.noRuns()),
                    withProblems ? HealthInfoUtil.listProblems(t.getTableHealth()) : null))
        .collect(Collectors.toList());
  }

  /**
   * Which rows of the tables list to return, and in which order. Already checked by the controller.
   *
   * @param catalogs only tables of these catalogs; empty means every catalog
   * @param databases only tables of these databases; empty means every database
   * @param search text to find in db.table, any case; null means no search
   * @param statuses only tables with these health statuses; empty means every status
   * @param optimizing only tables with optimizing on (true) or off (false); null means both
   * @param olakeCreated only tables OLake created (true) or did not (false); null means both
   * @param sortBySize sort by data size instead of health score
   * @param descending largest first
   * @param withProblems add each row's checks at Warning or Critical
   * @param page page number, from 1
   * @param pageSize rows per page
   */
  public record Query(
      Set<String> catalogs,
      Set<String> databases,
      String search,
      Set<String> statuses,
      Boolean optimizing,
      Boolean olakeCreated,
      boolean sortBySize,
      boolean descending,
      boolean withProblems,
      int page,
      int pageSize) {}
}

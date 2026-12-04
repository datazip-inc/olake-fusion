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
import io.olake.fusion.Constants;
import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.api.CatalogMeta;
import io.olake.fusion.api.OptimizingService;
import io.olake.fusion.client.OptimizingClientPools;
import io.olake.fusion.config.Configurations;
import io.olake.fusion.exception.ObjectNotExistsException;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.catalog.CatalogManager;
import io.olake.fusion.server.dashboard.ServerTableDescriptor;
import io.olake.fusion.server.dashboard.model.TableListItem;
import io.olake.fusion.server.dashboard.model.TableOperation;
import io.olake.fusion.server.dashboard.response.OkResponse;
import io.olake.fusion.server.dashboard.response.PageResult;
import io.olake.fusion.server.dashboard.utils.AmsUtil;
import io.olake.fusion.server.dashboard.utils.HealthInfoUtil;
import io.olake.fusion.server.health.HealthHistoryStore;
import io.olake.fusion.server.health.HealthStatus;
import io.olake.fusion.server.optimizing.OptimizingStatus;
import io.olake.fusion.server.persistence.TableRuntimeMeta;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.server.scheduler.inline.InlineTableExecutors;
import io.olake.fusion.server.scheduler.inline.TableHealthScoreExecutor;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.server.table.TableManager;
import io.olake.fusion.server.table.TableRuntimeProvider;
import io.olake.fusion.table.TableIdentifier;
import io.olake.fusion.table.descriptor.ConsumerInfo;
import io.olake.fusion.table.descriptor.DDLInfo;
import io.olake.fusion.table.descriptor.FusionSnapshotsOfTable;
import io.olake.fusion.table.descriptor.OperationType;
import io.olake.fusion.table.descriptor.OptimizingProcessInfo;
import io.olake.fusion.table.descriptor.OptimizingTaskInfo;
import io.olake.fusion.table.descriptor.PartitionBaseInfo;
import io.olake.fusion.table.descriptor.PartitionFileBaseInfo;
import io.olake.fusion.table.descriptor.ServerTableMeta;
import io.olake.fusion.table.descriptor.TableSummary;
import io.olake.fusion.table.descriptor.TagOrBranchInfo;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.thrift.org.apache.thrift.TException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.SnapshotRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/** The controller that handles table requests. */
public class TableController {
  private static final Logger LOG = LoggerFactory.getLogger(TableController.class);
  /** How long a refresh waits for the check, to stay inside the proxy's timeout. */
  static final long REFRESH_WAIT_MS = TimeUnit.SECONDS.toMillis(10);

  private static final Set<Integer> HISTORY_DAYS = Set.of(1, 3, 7);
  private static final int MAX_PAGE_SIZE = 500;

  private final CatalogManager catalogManager;
  private final TableManager tableManager;
  private final ServerTableDescriptor tableDescriptor;
  private final Configurations serviceConfig;
  private final TableRuntimeProvider tableRuntimeProvider;

  public TableController(
      CatalogManager catalogManager,
      TableManager tableManager,
      ServerTableDescriptor tableDescriptor,
      Configurations serviceConfig,
      TableRuntimeProvider tableRuntimeProvider) {
    this.catalogManager = catalogManager;
    this.tableManager = tableManager;
    this.tableDescriptor = tableDescriptor;
    this.serviceConfig = serviceConfig;
    this.tableRuntimeProvider = tableRuntimeProvider;
  }

  /**
   * get table detail.
   *
   * @param ctx - context for handling the request and response
   */
  public void getTableDetail(Context ctx) {
    ctx.json(
        OkResponse.of(
            tableDetail(ctx.pathParam("catalog"), ctx.pathParam("db"), ctx.pathParam("table"))));
  }

  /** The /details response: the table's metadata, its optimizing status and its stored health. */
  private ServerTableMeta tableDetail(String catalog, String database, String tableName) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(catalog)
            && StringUtils.isNotBlank(database)
            && StringUtils.isNotBlank(tableName),
        "catalog.database.tableName can not be empty in any element");
    Preconditions.checkState(catalogManager.catalogExist(catalog), "invalid catalog!");

    ServerTableMeta serverTableMeta =
        tableDescriptor.getTableDetail(
            TableIdentifier.of(catalog, database, tableName).buildTableIdentifier());
    TableSummary tableSummary = serverTableMeta.getTableSummary();
    Optional<ServerTableIdentifier> serverTableIdentifier =
        Optional.ofNullable(
            tableManager.getServerTableIdentifier(
                TableIdentifier.of(catalog, database, tableName).buildTableIdentifier()));
    if (serverTableIdentifier.isPresent()) {
      TableRuntimeMeta tableRuntimeMeta =
          tableManager.getTableRuntimeMata(serverTableIdentifier.get());
      if (tableRuntimeMeta != null) {
        OptimizingStatus status = OptimizingStatus.ofCode(tableRuntimeMeta.getStatusCode());
        if (status != null) {
          tableSummary.setOptimizingStatus(status.name());
        }
        io.olake.fusion.table.TableSummary summary = tableRuntimeMeta.getTableSummary();
        if (summary != null) {
          serverTableMeta.setHealth(HealthInfoUtil.toInfo(summary.getHealth()));
        }
      }
    } else {
      tableSummary.setOptimizingStatus(OptimizingStatus.IDLE.name());
    }
    if (serverTableMeta.getHealth() == null) {
      serverTableMeta.setHealth(HealthInfoUtil.toInfo(null));
    }
    return serverTableMeta;
  }

  /**
   * get list of optimizing processes. {@code type} and {@code status} as before ({@code type}
   * omitted returns every run, expiry runs included); {@code days} keeps runs started in the last N
   * days, {@code processId} one run (404 when it is unknown or no longer kept). Each run has health
   * before and after.
   *
   * @param ctx - context for handling the request and response
   */
  public void getOptimizingProcesses(Context ctx) {

    String catalog = ctx.pathParam("catalog");
    String db = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    String type = ctx.queryParam("type");

    if (StringUtils.isBlank(type)) {
      // treat all blank string to null
      type = null;
    }

    String status = ctx.queryParam("status");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    Integer days = intParam(ctx, "days");
    // a string in the API: anything that is not a run id is an unknown run
    String processIdParam = ctx.queryParam("processId");
    Long processId = null;
    if (StringUtils.isNotBlank(processIdParam)) {
      try {
        processId = Long.parseLong(processIdParam.trim());
      } catch (NumberFormatException e) {
        throw new ObjectNotExistsException("Process " + processIdParam);
      }
    }

    int offset = (page - 1) * pageSize;
    int limit = pageSize;
    Preconditions.checkArgument(offset >= 0, "offset[%s] must >= 0", offset);
    Preconditions.checkArgument(limit >= 0, "limit[%s] must >= 0", limit);
    Preconditions.checkArgument(days == null || days > 0, "invalid days: %s", days);
    Long startedAfter =
        days == null ? null : System.currentTimeMillis() - TimeUnit.DAYS.toMillis(days);

    TableIdentifier tableIdentifier = TableIdentifier.of(catalog, db, table);
    ProcessStatus processStatus =
        StringUtils.isBlank(status) ? null : ProcessStatus.valueOf(status);
    Pair<List<OptimizingProcessInfo>, Integer> optimizingProcessesInfo =
        tableDescriptor.getOptimizingProcessesInfo(
            tableIdentifier.buildTableIdentifier(),
            type,
            processStatus,
            startedAfter,
            processId,
            limit,
            offset);
    List<OptimizingProcessInfo> result = optimizingProcessesInfo.getLeft();
    int total = optimizingProcessesInfo.getRight();
    if (processId != null && total == 0) {
      throw new ObjectNotExistsException("Process " + processId);
    }

    ctx.json(OkResponse.of(PageResult.of(result, total)));
  }

  /**
   * The in-memory runtime of the table in the request path; ObjectNotExistsException (404) when
   * Fusion does not have the table or has not synced it yet.
   */
  private DefaultTableRuntime tableRuntime(Context ctx) {
    TableIdentifier table =
        TableIdentifier.of(ctx.pathParam("catalog"), ctx.pathParam("db"), ctx.pathParam("table"));
    ServerTableIdentifier identifier =
        tableManager.getServerTableIdentifier(table.buildTableIdentifier());
    DefaultTableRuntime runtime =
        identifier == null ? null : tableRuntimeProvider.getRuntime(identifier.getId());
    if (runtime == null) {
      throw new ObjectNotExistsException("Table " + table);
    }
    return runtime;
  }

  /**
   * Health over time: the score and every check's value at every checked snapshot of the last 1, 3
   * or 7 days, oldest first, with the compaction runs that committed them.
   *
   * @param ctx - context for handling the request and response
   */
  public void getHealthHistory(Context ctx) {
    Integer daysParam = intParam(ctx, "days");
    int days = daysParam == null ? 7 : daysParam;
    Preconditions.checkArgument(HISTORY_DAYS.contains(days), "days must be 1, 3 or 7: %s", days);

    long tableId = tableRuntime(ctx).getTableIdentifier().getId();
    long from = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(days);
    HealthHistoryStore store = HealthHistoryStore.getInstance();
    ctx.json(
        OkResponse.of(
            HealthInfoUtil.toHistory(
                store.rowsSince(tableId, from),
                store.runsBySnapshot(tableId, from),
                store.failedRunsSince(tableId, from))));
  }

  /**
   * Refreshes the table now and returns its /details. Its settings are reloaded from its properties
   * (optimizing on or off, crons, target size, snapshot expiry), so a change saved just before
   * shows in the tables list at once; then its health is checked, waiting up to 10 seconds. A check
   * that takes longer keeps running and is stored when done; the response then has the health
   * stored before, with its older {@code checkedAt}. A second refresh while a check runs waits on
   * the same check.
   *
   * @param ctx - context for handling the request and response
   */
  public void refreshTable(Context ctx) throws Exception {
    DefaultTableRuntime runtime = tableRuntime(ctx);
    TableHealthScoreExecutor executor =
        InlineTableExecutors.getInstance().getTableHealthScoreExecutor();
    Preconditions.checkState(executor != null, "health checks are not running");

    executor.refreshSettings(runtime);
    try {
      executor.checkAsync(runtime).get(REFRESH_WAIT_MS, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      // still checking: answer with the health stored so far
    } catch (ExecutionException e) {
      throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
    }
    ctx.json(
        OkResponse.of(
            tableDetail(ctx.pathParam("catalog"), ctx.pathParam("db"), ctx.pathParam("table"))));
  }

  public void getOptimizingTypes(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String db = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    TableIdentifier tableIdentifier = TableIdentifier.of(catalog, db, table);

    Map<String, String> values =
        tableDescriptor.getTableOptimizingTypes(tableIdentifier.buildTableIdentifier());
    ctx.json(OkResponse.of(values));
  }

  /**
   * Get tasks of optimizing process.
   *
   * @param ctx - context for handling the request and response
   */
  public void getOptimizingProcessTasks(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String db = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    String processId = ctx.pathParam("processId");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);

    int offset = (page - 1) * pageSize;
    int limit = pageSize;
    Preconditions.checkArgument(offset >= 0, "offset[%s] must >= 0", offset);
    Preconditions.checkArgument(limit >= 0, "limit[%s] must >= 0", limit);

    TableIdentifier tableIdentifier = TableIdentifier.of(catalog, db, table);
    List<OptimizingTaskInfo> optimizingTaskInfos =
        tableDescriptor.getOptimizingProcessTaskInfos(
            tableIdentifier.buildTableIdentifier(), processId);

    PageResult<OptimizingTaskInfo> pageResult = PageResult.of(optimizingTaskInfos, offset, limit);
    ctx.json(OkResponse.of(pageResult));
  }

  /**
   * get list of snapshots.
   *
   * @param ctx - context for handling the request and response
   */
  public void getTableSnapshots(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String database = ctx.pathParam("db");
    String tableName = ctx.pathParam("table");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    // ref means tag/branch
    String ref = ctx.queryParamAsClass("ref", String.class).getOrDefault(null);
    String operation =
        ctx.queryParamAsClass("operation", String.class)
            .getOrDefault(OperationType.ALL.displayName());
    OperationType operationType = OperationType.of(operation);

    List<FusionSnapshotsOfTable> snapshotsOfTables =
        tableDescriptor.getSnapshots(
            TableIdentifier.of(catalog, database, tableName).buildTableIdentifier(),
            ref,
            operationType);
    int offset = (page - 1) * pageSize;
    PageResult<FusionSnapshotsOfTable> pageResult =
        PageResult.of(snapshotsOfTables, offset, pageSize);
    ctx.json(OkResponse.of(pageResult));
  }

  /**
   * get detail of snapshot.
   *
   * @param ctx - context for handling the request and response
   */
  public void getSnapshotDetail(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String database = ctx.pathParam("db");
    String tableName = ctx.pathParam("table");
    String snapshotId = ctx.pathParam("snapshotId");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    String ref = ctx.queryParamAsClass("ref", String.class).getOrDefault(null);

    List<PartitionFileBaseInfo> result =
        tableDescriptor.getSnapshotDetail(
            TableIdentifier.of(catalog, database, tableName).buildTableIdentifier(),
            snapshotId,
            ref);
    int offset = (page - 1) * pageSize;
    PageResult<PartitionFileBaseInfo> amsPageResult = PageResult.of(result, offset, pageSize);
    ctx.json(OkResponse.of(amsPageResult));
  }

  /**
   * get partition list.
   *
   * @param ctx - context for handling the request and response
   */
  public void getTablePartitions(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String database = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    String filter = ctx.queryParamAsClass("filter", String.class).getOrDefault("");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);

    List<PartitionBaseInfo> partitionBaseInfos =
        tableDescriptor.getTablePartition(
            TableIdentifier.of(catalog, database, table).buildTableIdentifier());
    partitionBaseInfos =
        partitionBaseInfos.stream()
            .filter(e -> e.getPartition().contains(filter))
            .sorted(Comparator.comparing(PartitionBaseInfo::getPartition).reversed())
            .collect(Collectors.toList());
    int offset = (page - 1) * pageSize;
    PageResult<PartitionBaseInfo> amsPageResult =
        PageResult.of(partitionBaseInfos, offset, pageSize);
    ctx.json(OkResponse.of(amsPageResult));
  }

  /**
   * get file list of some partition, or of the whole table when specId is left out.
   *
   * @param ctx - context for handling the request and response
   */
  public void getPartitionFileListInfo(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String db = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    String partition = ctx.pathParam("partition");

    // without specId the whole table is listed and partition is ignored
    Integer specId = ctx.queryParamAsClass("specId", Integer.class).getOrDefault(null);
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    // optional sort=fileSize with order=asc|desc (default desc); left out keeps today's order
    String sort = StringUtils.trimToNull(ctx.queryParam("sort"));
    Preconditions.checkArgument(
        sort == null || "fileSize".equals(sort), "sort must be fileSize: %s", sort);
    String order = StringUtils.defaultIfBlank(ctx.queryParam("order"), "desc");
    Preconditions.checkArgument(
        "asc".equals(order) || "desc".equals(order), "order must be asc or desc: %s", order);

    List<PartitionFileBaseInfo> partitionFileBaseInfos =
        tableDescriptor.getTableFile(
            TableIdentifier.of(catalog, db, table).buildTableIdentifier(), partition, specId);
    if (sort != null) {
      Comparator<PartitionFileBaseInfo> bySize =
          Comparator.comparingLong(PartitionFileBaseInfo::getFileSize);
      partitionFileBaseInfos.sort("asc".equals(order) ? bySize : bySize.reversed());
    }
    int offset = (page - 1) * pageSize;
    PageResult<PartitionFileBaseInfo> amsPageResult =
        PageResult.of(partitionFileBaseInfos, offset, pageSize);
    ctx.json(OkResponse.of(amsPageResult));
  }

  /**
   * get table operations.
   *
   * @param ctx - context for handling the request and response
   */
  public void getTableOperations(Context ctx) throws Exception {
    String catalogName = ctx.pathParam("catalog");
    String db = ctx.pathParam("db");
    String tableName = ctx.pathParam("table");

    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    int offset = (page - 1) * pageSize;

    List<DDLInfo> ddlInfoList =
        tableDescriptor.getTableOperations(
            TableIdentifier.of(catalogName, db, tableName).buildTableIdentifier());
    Collections.reverse(ddlInfoList);
    PageResult<TableOperation> amsPageResult =
        PageResult.of(ddlInfoList, offset, pageSize, TableOperation::buildFromDDLInfo);
    ctx.json(OkResponse.of(amsPageResult));
  }

  /**
   * Every table across catalogs with its health, filtered, sorted and paged on the server. Rows
   * come from the in-memory table runtimes; last runs come from one query for the page.
   *
   * @param ctx - context for handling the request and response
   */
  public void getTableList(Context ctx) {
    Set<String> catalogs = commaList(ctx, "catalog");
    Set<String> databases = commaList(ctx, "db");
    String search = StringUtils.trimToNull(ctx.queryParam("search"));
    Set<String> statuses = commaList(ctx, "status");
    List<String> healthStatuses =
        List.of(HealthStatus.HEALTHY, HealthStatus.WARNING, HealthStatus.CRITICAL);
    Preconditions.checkArgument(
        healthStatuses.containsAll(statuses),
        "status must be one of %s: %s",
        healthStatuses,
        statuses);
    Boolean optimizing = ctx.queryParamAsClass("optimizing", Boolean.class).getOrDefault(null);
    String source = StringUtils.trimToNull(ctx.queryParam("source"));
    Preconditions.checkArgument(
        source == null || "olake".equals(source) || "external".equals(source),
        "source must be olake or external: %s",
        source);
    String sort = StringUtils.defaultIfBlank(ctx.queryParam("sort"), "healthScore");
    Preconditions.checkArgument(
        "healthScore".equals(sort) || "dataSize".equals(sort),
        "sort must be healthScore or dataSize: %s",
        sort);
    String order = StringUtils.defaultIfBlank(ctx.queryParam("order"), "asc");
    Preconditions.checkArgument(
        "asc".equals(order) || "desc".equals(order), "order must be asc or desc: %s", order);
    Set<String> include = commaList(ctx, "include");
    Preconditions.checkArgument(
        include.stream().allMatch("problems"::equals), "include must be problems: %s", include);
    int page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    int pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(50);
    Preconditions.checkArgument(page >= 1, "page must be 1 or more");
    Preconditions.checkArgument(
        pageSize >= 1 && pageSize <= MAX_PAGE_SIZE,
        "pageSize must be between 1 and %s",
        MAX_PAGE_SIZE);

    String needle = search == null ? null : search.toLowerCase(Locale.ROOT);
    List<DefaultTableRuntime> tables =
        tableRuntimeProvider.listIcebergRuntimes(catalogs).stream()
            .filter(
                t ->
                    databases.isEmpty() || databases.contains(t.getTableIdentifier().getDatabase()))
            .filter(
                t ->
                    needle == null
                        || (t.getTableIdentifier().getDatabase()
                                + "."
                                + t.getTableIdentifier().getTableName())
                            .toLowerCase(Locale.ROOT)
                            .contains(needle))
            .filter(
                t ->
                    statuses.isEmpty()
                        || statuses.contains(
                            TableListItem.healthStatus(t.store().getTableSummary())))
            .filter(t -> optimizing == null || t.getOptimizingConfig().isEnabled() == optimizing)
            .filter(t -> source == null || t.isOlakeCreated() == "olake".equals(source))
            .sorted(listOrder(sort, "desc".equals(order)))
            .collect(Collectors.toList());

    int offset = (page - 1) * pageSize;
    List<DefaultTableRuntime> pageTables =
        tables.subList(Math.min(offset, tables.size()), Math.min(offset + pageSize, tables.size()));
    Map<Long, Map<String, TableListItem.LastRun>> lastRuns =
        tableDescriptor.getLastRuns(
            pageTables.stream()
                .map(t -> t.getTableIdentifier().getId())
                .collect(Collectors.toList()));
    boolean withProblems = include.contains("problems");
    List<TableListItem> items =
        pageTables.stream()
            .map(
                t ->
                    new TableListItem(
                        t,
                        lastRuns.getOrDefault(
                            t.getTableIdentifier().getId(), TableListItem.noRuns()),
                        withProblems ? HealthInfoUtil.problems(t.getTableHealth()) : null))
            .collect(Collectors.toList());
    ctx.json(OkResponse.of(PageResult.of(items, tables.size())));
  }

  /**
   * An optional whole-number query parameter; null when it is absent. Read here rather than with
   * Javalin's typed parameters, so a value that is not a number gets a 400 in the API's error
   * format.
   */
  private static Integer intParam(Context ctx, String name) {
    String value = StringUtils.trimToNull(ctx.queryParam(name));
    if (value == null) {
      return null;
    }
    try {
      return Integer.valueOf(value);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(name + " must be a whole number: " + value);
    }
  }

  /** A comma list query parameter as a set, blank items dropped; empty when it is absent. */
  private static Set<String> commaList(Context ctx, String name) {
    return Arrays.stream(StringUtils.defaultString(ctx.queryParam(name)).split(","))
        .map(String::trim)
        .filter(StringUtils::isNotEmpty)
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  // tables not checked yet sort last in either order; ties by catalog.db.table
  private static Comparator<DefaultTableRuntime> listOrder(String sort, boolean desc) {
    Comparator<DefaultTableRuntime> order =
        "dataSize".equals(sort)
            ? Comparator.comparingLong(DefaultTableRuntime::getDataSize)
            : Comparator.comparing(
                (DefaultTableRuntime t) ->
                    t.getTableHealth() == null ? null : t.getTableHealth().getScore(),
                Comparator.nullsLast(
                    desc
                        ? Comparator.<Integer>reverseOrder()
                        : Comparator.<Integer>naturalOrder()));
    if (desc && "dataSize".equals(sort)) {
      order = order.reversed();
    }
    return order
        .thenComparing(t -> t.getTableIdentifier().getCatalog())
        .thenComparing(t -> t.getTableIdentifier().getDatabase())
        .thenComparing(t -> t.getTableIdentifier().getTableName());
  }

  /**
   * get databases of some catalog.
   *
   * @param ctx - context for handling the request and response
   */
  public void getDatabaseList(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String keywords = ctx.queryParam("keywords");

    List<String> dbList =
        catalogManager.getServerCatalog(catalog).listDatabases().stream()
            .filter(item -> StringUtils.isBlank(keywords) || item.contains(keywords))
            .collect(Collectors.toList());
    ctx.json(OkResponse.of(dbList));
  }

  /**
   * get list of catalogs.
   *
   * @param ctx - context for handling the request and response
   */
  public void getCatalogs(Context ctx) {
    List<CatalogMeta> catalogs = catalogManager.listCatalogMetas();
    ctx.json(OkResponse.of(catalogs));
  }

  public void getTableTags(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String database = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    List<TagOrBranchInfo> partitionBaseInfos =
        tableDescriptor.getTableTags(
            TableIdentifier.of(catalog, database, table).buildTableIdentifier());
    int offset = (page - 1) * pageSize;
    PageResult<TagOrBranchInfo> amsPageResult = PageResult.of(partitionBaseInfos, offset, pageSize);
    ctx.json(OkResponse.of(amsPageResult));
  }

  public void getTableBranches(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String database = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    List<TagOrBranchInfo> partitionBaseInfos =
        tableDescriptor.getTableBranches(
            TableIdentifier.of(catalog, database, table).buildTableIdentifier());
    putMainBranchFirst(partitionBaseInfos);
    int offset = (page - 1) * pageSize;
    PageResult<TagOrBranchInfo> amsPageResult = PageResult.of(partitionBaseInfos, offset, pageSize);
    ctx.json(OkResponse.of(amsPageResult));
  }

  public void getTableConsumerInfos(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String database = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    Integer page = ctx.queryParamAsClass("page", Integer.class).getOrDefault(1);
    Integer pageSize = ctx.queryParamAsClass("pageSize", Integer.class).getOrDefault(20);
    List<ConsumerInfo> consumerInfos =
        tableDescriptor.getTableConsumersInfos(
            TableIdentifier.of(catalog, database, table).buildTableIdentifier());
    int offset = (page - 1) * pageSize;
    PageResult<ConsumerInfo> amsPageResult = PageResult.of(consumerInfos, offset, pageSize);
    ctx.json(OkResponse.of(amsPageResult));
  }

  /**
   * cancel the running optimizing process of one certain table.
   *
   * @param ctx - context for handling the request and response
   */
  public void cancelOptimizingProcess(Context ctx) {
    String catalog = ctx.pathParam("catalog");
    String db = ctx.pathParam("db");
    String table = ctx.pathParam("table");
    String processIds = ctx.pathParam("processId");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(catalog)
            && StringUtils.isNotBlank(db)
            && StringUtils.isNotBlank(table),
        "catalog.database.tableName can not be empty in any element");
    Preconditions.checkState(catalogManager.catalogExist(catalog), "invalid catalog!");
    long processId = Long.parseLong(processIds);
    ServerTableIdentifier serverTableIdentifier =
        tableManager.getServerTableIdentifier(
            TableIdentifier.of(catalog, db, table).buildTableIdentifier());
    TableProcessMeta processMeta = tableManager.getTableProcessMeta(processId);
    Preconditions.checkState(
        processMeta != null, "table process meta not found, processId: %s", processId);
    Preconditions.checkState(
        processMeta.getTableId() == serverTableIdentifier.getId(),
        "table process meta tableId not match, processId: %s, tableId: %s",
        processId,
        serverTableIdentifier.getId());

    OptimizingService.Iface client =
        OptimizingClientPools.getClient(
            AmsUtil.getAMSThriftAddress(serviceConfig, Constants.THRIFT_OPTIMIZING_SERVICE_NAME));
    try {
      client.cancelProcess(processId);
    } catch (TException e) {
      throw new IllegalStateException("Failed to cancel optimizing process:" + e.getMessage());
    }
    ctx.json(OkResponse.ok());
  }

  private void putMainBranchFirst(List<TagOrBranchInfo> branchInfos) {
    if (branchInfos.size() <= 1) {
      return;
    }
    branchInfos.stream()
        .filter(branch -> SnapshotRef.MAIN_BRANCH.equals(branch.getName()))
        .findFirst()
        .ifPresent(
            mainBranch -> {
              branchInfos.remove(mainBranch);
              branchInfos.add(0, mainBranch);
            });
  }
}

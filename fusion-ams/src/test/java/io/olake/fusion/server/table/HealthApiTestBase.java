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

package io.olake.fusion.server.table;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.javalin.Javalin;
import io.javalin.http.HttpCode;
import io.olake.fusion.BasicTableTestHelper;
import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.TableFormat;
import io.olake.fusion.TableTestHelper;
import io.olake.fusion.api.CatalogMeta;
import io.olake.fusion.catalog.BasicCatalogTestHelper;
import io.olake.fusion.config.Configurations;
import io.olake.fusion.io.DataTestHelpers;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.AMSServiceTestBase;
import io.olake.fusion.server.FusionServiceContainer;
import io.olake.fusion.server.dashboard.DashboardServer;
import io.olake.fusion.server.dashboard.JavalinJsonMapper;
import io.olake.fusion.server.dashboard.response.ErrorResponse;
import io.olake.fusion.server.health.HealthStore;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.scheduler.inline.InlineTableExecutors;
import io.olake.fusion.server.scheduler.inline.TableHealthScoreExecutor;
import io.olake.fusion.server.terminal.TerminalManager;
import io.olake.fusion.table.TableHealth;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.io.OutputFile;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Base of the Observability V0 API tests: real HTTP requests to the dashboard's own routes and
 * error handler, on Iceberg tables of a Hadoop catalog in a temp folder (no Hive metastore). Health
 * is checked only when a test asks for it, so every result is deterministic.
 */
public abstract class HealthApiTestBase extends AMSServiceTestBase {

  protected static final String CATALOG = TableTestHelper.TEST_CATALOG_NAME;
  protected static final List<String> CHECKS =
      List.of(
          "SMALL_FILES",
          "MEDIUM_FILES",
          "EQUALITY_DELETES",
          "POSITION_DELETES",
          "SNAPSHOT_BUILDUP");
  protected static final List<String> JOBS = List.of("minor", "major", "full", "expiry");
  /** Properties of a table whose small test files are all at target size, so it scores 100. */
  protected static final Map<String, String> SMALL_TARGET =
      Map.of("self-optimizing.target-size", "1024");

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private static TableService executorsSetUpFor;

  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private CatalogMeta catalogMeta;
  private Catalog icebergCatalog;
  private Javalin server;
  private String baseUrl;
  private final List<TableIdentifier> tables = new ArrayList<>();
  private final Runs runs = new Runs();
  /** The server container the dashboard reads the table service from; tests may re-stub it. */
  protected FusionServiceContainer ams;

  private static final HealthStore HEALTH_STORE = new HealthStore();

  @Before
  public void startApi() throws IOException {
    if (executorsSetUpFor != tableService()) {
      InlineTableExecutors.getInstance().setup(tableService(), new Configurations(), HEALTH_STORE);
      executorsSetUpFor = tableService();
    }
    // as OLake-UI creates catalogs: no table cache, so every load sees the latest commit
    BasicCatalogTestHelper catalogHelper =
        new BasicCatalogTestHelper(TableFormat.ICEBERG, Map.of("cache-enabled", "false"));
    catalogMeta = catalogHelper.buildCatalogMeta(temp.newFolder().getPath());
    CATALOG_MANAGER.createCatalog(catalogMeta);
    icebergCatalog = catalogHelper.buildIcebergCatalog(catalogMeta);
    // the connection test of a new catalog creates test_olake.test_olake; not part of any test
    icebergCatalog.dropTable(TableIdentifier.of("test_olake", "test_olake"), true);
    tableService().exploreTableRuntimes();

    ams = mock(FusionServiceContainer.class);
    when(ams.getTableService()).thenReturn(tableService());
    DashboardServer dashboard =
        new DashboardServer(
            new Configurations(),
            CATALOG_MANAGER,
            TABLE_MANAGER,
            OPTIMIZER_MANAGER,
            mock(TerminalManager.class),
            HEALTH_STORE,
            ams);
    server =
        Javalin.create(
            config -> {
              config.jsonMapper(JavalinJsonMapper.createDefaultJsonMapper());
              config.showJavalinBanner = false;
            });
    server.routes(() -> dashboard.endpoints().addEndpoints());
    server.exception(Exception.class, dashboard::handleException);
    server.error(
        HttpCode.NOT_FOUND.getStatus(),
        ctx -> ctx.json(new ErrorResponse(HttpCode.NOT_FOUND, "page not found!", "")));
    server.start(0);
    baseUrl = "http://localhost:" + server.port();
  }

  @After
  public void stopApi() {
    if (server != null) {
      server.stop();
    }
    tables.forEach(id -> icebergCatalog.dropTable(id, true));
    tableService().exploreTableRuntimes();
    CATALOG_MANAGER.dropCatalog(catalogMeta.getCatalogName());
  }

  // ------------------------------------------------------------------ tables

  protected Table createTable(
      String db, String name, boolean partitioned, Map<String, String> props) {
    BasicTableTestHelper helper = new BasicTableTestHelper(false, partitioned);
    Namespace namespace = Namespace.of(db);
    SupportsNamespaces namespaces = (SupportsNamespaces) icebergCatalog;
    if (!namespaces.namespaceExists(namespace)) {
      namespaces.createNamespace(namespace);
    }
    TableIdentifier id = TableIdentifier.of(db, name);
    Table table =
        icebergCatalog.createTable(id, helper.tableSchema(), helper.partitionSpec(), props);
    tables.add(id);
    tableService().exploreTableRuntimes();
    return table;
  }

  protected Table createTable(String db, String name) {
    return createTable(db, name, false, Map.of());
  }

  protected Table load(String db, String name) {
    return icebergCatalog.loadTable(TableIdentifier.of(db, name));
  }

  protected DefaultTableRuntime runtime(String db, String name) {
    ServerTableIdentifier id =
        tableManager().listManagedTables().stream()
            .filter(
                t ->
                    t.getCatalog().equals(CATALOG)
                        && t.getDatabase().equals(db)
                        && t.getTableName().equals(name))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no runtime for " + db + "." + name));
    return getDefaultTableRuntime(id.getId());
  }

  /**
   * Appends {@code files} data files of {@code rows} rows each; ids follow on from {@code first}.
   */
  protected List<DataFile> append(Table table, int first, int files, int rows) {
    List<DataFile> written = new ArrayList<>();
    for (int f = 0; f < files; f++) {
      int start = first + f * rows;
      List<Record> records =
          IntStream.range(start, start + rows)
              .mapToObj(
                  id ->
                      DataTestHelpers.createRecord(
                          id, "name" + id, 0L, "2022-01-0" + (1 + id % 3) + "T12:00:00"))
              .collect(Collectors.toList());
      written.addAll(DataTestHelpers.writeAndCommitDataFiles(table, records));
    }
    return written;
  }

  /** Commits one equality delete file on {@code id} with the given ids (unpartitioned tables). */
  protected DeleteFile equalityDeletes(Table table, int... ids) throws IOException {
    Schema deleteSchema = table.schema().select("id");
    int[] fieldIds = {table.schema().findField("id").fieldId()};
    GenericAppenderFactory factory =
        new GenericAppenderFactory(table.schema(), table.spec(), fieldIds, deleteSchema, null);
    OutputFile out =
        table
            .io()
            .newOutputFile(
                table.locationProvider().newDataLocation("eq-" + UUID.randomUUID() + ".parquet"));
    EqualityDeleteWriter<Record> writer =
        factory.newEqDeleteWriter(
            EncryptedFiles.plainAsEncryptedOutput(out), FileFormat.PARQUET, null);
    try (EqualityDeleteWriter<Record> w = writer) {
      for (int id : ids) {
        GenericRecord record = GenericRecord.create(deleteSchema);
        record.setField("id", id);
        w.write(record);
      }
    }
    DeleteFile file = writer.toDeleteFile();
    table.newRowDelta().addDeletes(file).commit();
    return file;
  }

  /** Commits position deletes of the given rows of {@code dataFile}. */
  protected void positionDeletes(Table table, DataFile dataFile, List<Long> positions) {
    List<DeleteFile> files = DataTestHelpers.writePosDeletes(table, dataFile, positions);
    org.apache.iceberg.RowDelta delta = table.newRowDelta();
    files.forEach(delta::addDeletes);
    delta.commit();
  }

  /** Replaces the given files with one file of the same rows, as a compaction commit would. */
  protected void rewrite(Table table, List<DataFile> old, int first, int rows) {
    List<Record> records =
        IntStream.range(first, first + rows)
            .mapToObj(
                id ->
                    DataTestHelpers.createRecord(
                        id, "name" + id, 0L, "2022-01-0" + (1 + id % 3) + "T12:00:00"))
            .collect(Collectors.toList());
    List<DataFile> merged = DataTestHelpers.writeDataFiles(table, records);
    table
        .newRewrite()
        .rewriteFiles(Set.copyOf(old), Set.copyOf(merged))
        .set(io.olake.fusion.op.SnapshotSummary.SNAPSHOT_PRODUCER, "OPTIMIZE")
        .commit();
  }

  // ------------------------------------------------------------------ health

  protected TableHealthScoreExecutor healthExecutor() {
    return InlineTableExecutors.getInstance().getTableHealthScoreExecutor();
  }

  /** Checks the table now, as the scheduled job does; {@code force} as a refresh does. */
  protected TableHealth check(String db, String name, boolean force) {
    DefaultTableRuntime runtime = runtime(db, name);
    runtime.refresh(tableService().loadTable(runtime.getTableIdentifier()));
    return healthExecutor().check(runtime, force);
  }

  protected TableHealth check(String db, String name) {
    return check(db, name, true);
  }

  // ------------------------------------------------------------------ runs

  /** Adds a finished run to table_process, as the optimizer would leave it. */
  protected long insertRun(
      String db, String name, String type, ProcessStatus status, Map<String, String> summary) {
    long tableId = runtime(db, name).getTableIdentifier().getId();
    long processId = ThreadLocalRandom.current().nextLong(1_000_000_000L, Long.MAX_VALUE);
    runs.insert(tableId, processId, type, status, summary);
    return processId;
  }

  private static class Runs extends PersistentBase {
    void insert(
        long tableId,
        long processId,
        String type,
        ProcessStatus status,
        Map<String, String> summary) {
      long now = System.currentTimeMillis();
      doAs(
          TableProcessMapper.class,
          mapper -> {
            mapper.insertProcess(
                tableId,
                processId,
                "",
                status,
                type,
                status.name().toLowerCase(),
                "AMORO",
                0,
                now - 60_000,
                new HashMap<>(),
                new HashMap<>(summary));
            mapper.updateProcess(
                tableId,
                processId,
                "",
                status,
                status.name().toLowerCase(),
                0,
                now,
                status == ProcessStatus.FAILED ? "failed in a test" : null,
                new HashMap<>(),
                new HashMap<>(summary));
          });
    }
  }

  // ------------------------------------------------------------------ HTTP

  protected static String tablePath(String db, String name) {
    return "/api/ams/v1/tables/catalogs/" + CATALOG + "/dbs/" + db + "/tables/" + name;
  }

  protected Response get(String path) {
    return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).GET());
  }

  protected Response post(String path) {
    return send(
        HttpRequest.newBuilder(URI.create(baseUrl + path))
            .POST(HttpRequest.BodyPublishers.noBody()));
  }

  private static Response send(HttpRequest.Builder request) {
    try {
      HttpResponse<String> response =
          HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
      return new Response(response.statusCode(), JSON.readTree(response.body()));
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  /** One API response: the HTTP status and the JSON body. */
  protected static class Response {
    public final int status;
    public final JsonNode body;

    Response(int status, JsonNode body) {
      this.status = status;
      this.body = body;
    }

    /** The result of a successful call; fails the test otherwise. */
    public JsonNode result() {
      Assert.assertEquals("HTTP status", 200, status);
      Assert.assertEquals("code in the body: " + body, 200, body.path("code").asInt());
      return body.get("result");
    }

    /** Fails unless this is the spec's error: HTTP 200, {message, code, requestId}. */
    public void assertError(int code) {
      Assert.assertEquals("HTTP status (errors are HTTP 200): " + body, 200, status);
      Assert.assertEquals("error code: " + body, code, body.path("code").asInt());
      List<String> keys = new ArrayList<>();
      body.fieldNames().forEachRemaining(keys::add);
      Assert.assertEquals(
          "ErrorResponse fields", Set.of("message", "code", "requestId"), Set.copyOf(keys));
    }
  }

  // ------------------------------------------------------------------ spec rules

  /** A health section as the spec defines it (APIs 3 and 6). */
  protected static void assertHealthRules(JsonNode health) {
    Assert.assertTrue("snapshotId is a string", health.get("snapshotId").isTextual());
    Assert.assertTrue("checkedAt is set", health.get("checkedAt").isNumber());
    List<String> names = new ArrayList<>();
    double added = 0;
    boolean criticalCheck = false;
    for (JsonNode check : health.get("checks")) {
      String name = check.get("check").asText();
      names.add(name);
      double latency = check.get("addedLatency").asDouble();
      Assert.assertTrue(name + " addedLatency is 0 or more", latency >= 0);
      added += latency;
      Assert.assertFalse(name + " has a reason", check.path("reason").asText().isEmpty());
      criticalCheck |= "CRITICAL".equals(check.get("status").asText());
      assertLimits(name, check);
    }
    Assert.assertEquals("the five checks in spec order", CHECKS, names);
    int score = health.get("score").asInt();
    Assert.assertEquals(
        "score = round(100 / (1 + Σ addedLatency))", Math.round(100 / (1 + added)), score, 1);
    String tier =
        score >= 80
            ? (criticalCheck ? "WARNING" : "HEALTHY")
            : score >= 50 ? "WARNING" : "CRITICAL";
    Assert.assertEquals("status from score " + score, tier, health.get("status").asText());
  }

  protected static void assertLimits(String check, JsonNode limits) {
    Map<String, double[]> expected =
        Map.of(
            "SMALL_FILES", new double[] {0.20, 0.50},
            "MEDIUM_FILES", new double[] {Double.NaN, 0.50},
            "EQUALITY_DELETES", new double[] {0.01, 0.05},
            "POSITION_DELETES", new double[] {0.02, 0.10},
            "SNAPSHOT_BUILDUP", new double[] {1000, 4000});
    double[] want = expected.get(check);
    if (Double.isNaN(want[0])) {
      Assert.assertTrue(check + " has no warning limit", limits.get("warningLimit").isNull());
    } else {
      Assert.assertEquals(
          check + " warningLimit", want[0], limits.get("warningLimit").asDouble(), 0);
    }
    Assert.assertEquals(
        check + " criticalLimit", want[1], limits.get("criticalLimit").asDouble(), 0);
  }

  protected static List<String> fieldNames(JsonNode node) {
    List<String> names = new ArrayList<>();
    for (Iterator<String> it = node.fieldNames(); it.hasNext(); ) {
      names.add(it.next());
    }
    return names;
  }

  protected static List<String> tableNames(JsonNode list) {
    List<String> names = new ArrayList<>();
    list.forEach(row -> names.add(row.get("db").asText() + "." + row.get("table").asText()));
    return names;
  }
}

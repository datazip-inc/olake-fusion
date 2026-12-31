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

package io.olake.fusion.perf.benchmark;

import io.olake.fusion.perf.core.CompactionType;
import io.olake.fusion.perf.core.FusionApi;
import io.olake.fusion.perf.core.FusionProcess;
import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.PerfException;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The Fusion arm: Fusion's catalog and optimizer for the benchmark, the table's compaction
 * settings, and the Runs Fusion's crons start, read from its REST API.
 */
final class FusionArm {
  private static final Logger LOG = LoggerFactory.getLogger(FusionArm.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String API = "/api/ams/v1";
  private static final Duration OPTIMIZER_TIMEOUT = Duration.ofMinutes(5);
  private static final Duration HEARTBEAT = Duration.ofSeconds(60);
  private static final long POLL_MILLIS = 10_000;

  /** The single benchmark table may use the whole optimizer. */
  private static final String FULL_QUOTA = "1.0";

  private final BenchmarkEnv env;
  /**
   * Runs created before this are an earlier run's: the table is re-registered under the same name,
   * and Fusion can keep its history.
   */
  private final Instant notBefore;
  /** Runs already recorded, by process id. */
  private final Set<String> recorded = new HashSet<>();

  FusionArm(BenchmarkEnv env) {
    this(env, Instant.EPOCH);
  }

  FusionArm(BenchmarkEnv env, Instant notBefore) {
    this.env = env;
    this.notBefore = notBefore;
  }

  /**
   * Registers the REST catalog in Fusion (once), and restarts the optimizer of {@code
   * fusion.optimizer-group} with {@code parallelism} threads and at most as many executors, the
   * other Spark settings being the stack's production values.
   */
  void setup() {
    PerfConfig config = env.settings().config();
    FusionApi fusion = env.fusion();
    String catalog = env.settings().catalogName();
    String group = config.require("fusion.optimizer-group");
    boolean exists = false;
    for (JsonNode item : fusion.get(API + "/catalogs")) {
      exists |= catalog.equals(item.path("catalogName").asText());
    }
    if (!exists) {
      fusion.call("POST", API + "/catalogs", catalogJson(catalog, group).toString());
      LOG.info("registered catalog {} in Fusion", catalog);
    }

    int parallelism = env.settings().parallelism();
    ObjectNode groupJson = MAPPER.createObjectNode();
    groupJson.put("name", group);
    groupJson.put("container", config.require("fusion.optimizer-container"));
    groupJson
        .putObject("properties")
        .put("spark-conf.spark.dynamicAllocation.maxExecutors", String.valueOf(parallelism))
        .put("spark-conf.spark.executor.memory", config.require("fusion.executor-memory"))
        .put(
            "spark-conf.spark.executor.memoryOverheadFactor",
            config.require("fusion.executor-memory-overhead-factor"));
    fusion.call("PUT", API + "/optimize/resourceGroups", groupJson.toString());
    for (JsonNode optimizer : optimizers(fusion, group)) {
      fusion.call("DELETE", API + "/optimize/optimizers/" + optimizer.path("jobId").asText(), null);
    }
    fusion.call(
        "POST",
        API + "/optimize/optimizerGroups/" + group + "/optimizers",
        "{\"parallelism\":" + parallelism + "}");
    waitForOptimizer(fusion, group);
  }

  /** --compaction: enables optimization and sets Fusion's crons, once; Fusion runs them. */
  void configure(Table table) {
    UpdateProperties update =
        table
            .updateProperties()
            .set("self-optimizing.enabled", "true")
            .set("self-optimizing.quota", FULL_QUOTA)
            .set("self-optimizing.target-size", String.valueOf(env.settings().targetSizeBytes()));
    for (CompactionType type : CompactionType.values()) {
      update.set(type.cronProperty(), env.settings().fusionCron(type.name()));
    }
    update.commit();
    LOG.info("{}: Fusion crons set", table.name());
  }

  /**
   * Records every Run of this benchmark run that ended since the last call, failed ones too;
   * skipped ones did nothing.
   */
  void record(TableIdentifier table, ArmResources resources, Results results) {
    for (FusionProcess process : processes(table)) {
      if (process.isFinal()
          && !"SKIPPED".equals(process.status())
          && recorded.add(process.processId())) {
        Instant start = Instant.ofEpochMilli(process.startTime());
        Instant end = Instant.ofEpochMilli(process.finishTime());
        results.commit(
            Arm.FUSION, resources.row(typeName(process.type()), process.status(), start, end));
        LOG.info(
            "{}: Fusion run {} {} {}",
            table,
            process.processId(),
            process.type(),
            process.status());
      }
    }
  }

  /**
   * Waits, up to {@code timeout}, for the Runs running now to end, as the Spark arm's last
   * compaction is waited for; Runs that start meanwhile are not waited for.
   */
  void awaitRunning(TableIdentifier table, Duration timeout) throws InterruptedException {
    Set<String> running = new HashSet<>();
    for (FusionProcess process : processes(table)) {
      if (!process.isFinal()) {
        running.add(process.processId());
      }
    }
    Instant deadline = Instant.now().plus(timeout);
    while (!running.isEmpty()) {
      if (Instant.now().isAfter(deadline)) {
        LOG.warn("{}: Fusion runs {} still running after {}", table, running, timeout);
        return;
      }
      LOG.info("{}: waiting for Fusion runs {}", table, running);
      Thread.sleep(POLL_MILLIS);
      for (FusionProcess process : processes(table)) {
        if (process.isFinal()) {
          running.remove(process.processId());
        }
      }
    }
  }

  /** The table's Runs created since {@code notBefore}. */
  private List<FusionProcess> processes(TableIdentifier table) {
    List<FusionProcess> out = new ArrayList<>();
    for (FusionProcess process :
        env.fusion().optimizingProcesses(env.settings().catalogName(), table)) {
      if (process.startTime() >= notBefore.toEpochMilli()) {
        out.add(process);
      }
    }
    return out;
  }

  /** Fusion's type as OLake-UI names it: Lite, Medium or Full. */
  static String typeName(String optimizingType) {
    switch (optimizingType) {
      case "MINOR":
        return "lite";
      case "MAJOR":
        return "medium";
      case "FULL":
        return "full";
      default:
        return optimizingType.toLowerCase(Locale.ROOT);
    }
  }

  private ObjectNode catalogJson(String catalog, String group) {
    PerfConfig config = env.settings().config();
    Map<String, String> storage = env.settings().stackStorageProperties();
    ObjectNode json = MAPPER.createObjectNode();
    json.put("name", catalog);
    json.put("type", "rest");
    json.put("optimizerGroup", group);
    json.putArray("tableFormatList").add("ICEBERG");
    json.putObject("storageConfig")
        .put("storage.type", "S3")
        .put("storage.s3.endpoint", storage.get("s3.endpoint"))
        .put("storage.s3.region", storage.get("client.region"));
    json.putObject("authConfig")
        .put("auth.type", "AKSK")
        .put("auth.aksk.access-key", storage.get("s3.access-key-id"))
        .put("auth.aksk.secret-key", storage.get("s3.secret-access-key"));
    ObjectNode properties = json.putObject("properties");
    properties.put("uri", config.require("catalog.stack-uri"));
    properties.put("warehouse", config.require("catalog.warehouse"));
    properties.put("io-impl", BenchmarkEnv.S3_FILE_IO);
    properties.put("s3.path-style-access", "true");
    properties.put("cache-enabled", "false");
    // as OLake-UI creates a catalog: tables start with optimization off
    properties.put("table.self-optimizing.enabled", "false");
    json.putObject("tableProperties");
    return json;
  }

  private static JsonNode optimizers(FusionApi fusion, String group) {
    return fusion
        .get(API + "/optimize/optimizerGroups/" + group + "/optimizers?page=1&pageSize=100")
        .path("list");
  }

  private static void waitForOptimizer(FusionApi fusion, String group) {
    Instant deadline = Instant.now().plus(OPTIMIZER_TIMEOUT);
    while (Instant.now().isBefore(deadline)) {
      for (JsonNode optimizer : optimizers(fusion, group)) {
        if (System.currentTimeMillis() - optimizer.path("touchTime").asLong()
            < HEARTBEAT.toMillis()) {
          LOG.info("optimizer {} of {} is up", optimizer.path("jobId").asText(), group);
          return;
        }
      }
      try {
        Thread.sleep(5_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new PerfException("interrupted waiting for the optimizer");
      }
    }
    throw new PerfException("no live optimizer in " + group + " after " + OPTIMIZER_TIMEOUT);
  }
}

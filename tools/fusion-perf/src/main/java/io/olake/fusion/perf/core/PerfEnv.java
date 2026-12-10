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

package io.olake.fusion.perf.core;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIO;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Connections of one run: the Iceberg catalog the test table lives in (the JDBC catalog Fusion also
 * reads), a FileIO on the same storage, the Fusion REST API and, when set, the optimizer's pods and
 * the user's query engine.
 */
public final class PerfEnv implements AutoCloseable {
  private static final String JDBC_CATALOG = "org.apache.iceberg.jdbc.JdbcCatalog";
  private static final String S3_FILE_IO = "org.apache.iceberg.aws.s3.S3FileIO";
  private static final Duration MEMORY_SAMPLE_INTERVAL = Duration.ofSeconds(5);

  private final PerfConfig config;
  private final Catalog catalog;
  private final FileIO io;
  private final TableIdentifier tableId;
  private final FusionApi fusion;
  private final ExecutorPods executorPods;
  private final DriverPod driverPod;
  private final MemorySampler memorySampler;
  private final QueryEngine queryEngine;

  public PerfEnv(PerfConfig config) {
    this.config = config;
    this.tableId = TableIdentifier.parse(config.require("table.name"));
    this.catalog =
        CatalogUtil.buildIcebergCatalog(
            fusionCatalog(), catalogProperties(config), new Configuration());
    this.io = CatalogUtil.loadFileIO(S3_FILE_IO, storageProperties(config), new Configuration());
    this.fusion =
        new FusionApi(
            config.require("fusion.url"),
            config.require("fusion.user"),
            config.require("fusion.password"));
    String kubectl = config.get("k8s.kubectl", null);
    this.executorPods = kubectl == null ? null : new ExecutorPods(new Kubectl(kubectl));
    this.driverPod = kubectl == null ? null : new DriverPod(new Kubectl(kubectl));
    this.memorySampler =
        kubectl == null ? null : new MemorySampler(new Kubectl(kubectl), MEMORY_SAMPLE_INTERVAL);
    String sparkConnect = config.get("query.spark-connect-url", null);
    this.queryEngine =
        sparkConnect == null ? null : new QueryEngine(sparkConnect, config, fusionCatalog());
  }

  /** The catalog name in Fusion; the local Iceberg catalog uses the same name. */
  public String fusionCatalog() {
    return config.require("fusion.catalog");
  }

  public Catalog catalog() {
    return catalog;
  }

  /** Reads and writes the storage the catalog's tables live on (datasets, run prefixes). */
  public FileIO io() {
    return io;
  }

  public TableIdentifier tableId() {
    return tableId;
  }

  public FusionApi fusion() {
    return fusion;
  }

  /**
   * The optimizer's executor pods ({@code k8s.kubectl}), or null when resources are not measured.
   */
  public ExecutorPods executorPods() {
    return executorPods;
  }

  /** The optimizer's driver ({@code k8s.kubectl}), or null when resources are not measured. */
  public DriverPod driverPod() {
    return driverPod;
  }

  /**
   * Samples the optimizer's driver and executor memory ({@code k8s.kubectl}), or null when
   * resources are not measured.
   */
  public MemorySampler memorySampler() {
    return memorySampler;
  }

  /** The user's query engine ({@code query.spark-connect-url}), or null when Q1 is not run. */
  public QueryEngine queryEngine() {
    return queryEngine;
  }

  /** A JDBC catalog with S3FileIO, matching the catalog registered in Fusion. */
  private static Map<String, String> catalogProperties(PerfConfig config) {
    Map<String, String> properties = storageProperties(config);
    properties.put(CatalogProperties.CATALOG_IMPL, JDBC_CATALOG);
    properties.put(CatalogProperties.URI, config.require("catalog.uri"));
    properties.put("jdbc.user", config.require("catalog.jdbc.user"));
    properties.put("jdbc.password", config.require("catalog.jdbc.password"));
    properties.put("jdbc.schema-version", "V1");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, config.require("catalog.warehouse"));
    properties.put(CatalogProperties.FILE_IO_IMPL, S3_FILE_IO);
    properties.put(CatalogProperties.CACHE_ENABLED, "false");
    return properties;
  }

  /**
   * S3FileIO settings. Without {@code s3.endpoint} it talks to AWS S3; without {@code
   * s3.access-key-id} it uses the AWS default credentials (for example the variables set by the
   * workflow's OIDC step).
   */
  private static Map<String, String> storageProperties(PerfConfig config) {
    Map<String, String> properties = new HashMap<>();
    String endpoint = config.get("s3.endpoint", null);
    if (endpoint != null) {
      properties.put("s3.endpoint", endpoint);
      properties.put("s3.path-style-access", "true");
    }
    String accessKey = config.get("s3.access-key-id", null);
    if (accessKey != null) {
      properties.put("s3.access-key-id", accessKey);
      properties.put("s3.secret-access-key", config.require("s3.secret-access-key"));
    }
    properties.put("client.region", config.require("s3.region"));
    properties.put("http-client.type", "urlconnection");
    return properties;
  }

  @Override
  public void close() {
    if (queryEngine != null) {
      queryEngine.close();
    }
    io.close();
    if (catalog instanceof Closeable) {
      try {
        ((Closeable) catalog).close();
      } catch (IOException e) {
        throw new PerfException("Failed to close catalog " + fusionCatalog(), e);
      }
    }
  }
}

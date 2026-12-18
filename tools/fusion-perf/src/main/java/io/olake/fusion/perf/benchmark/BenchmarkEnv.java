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

import io.olake.fusion.perf.core.FusionApi;
import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.PerfException;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.io.FileIO;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Connections of the benchmark: the REST catalog both arms' tables live in, a FileIO on the same
 * storage (the CDC sets), and Fusion's REST API.
 */
final class BenchmarkEnv implements AutoCloseable {
  private static final String REST_CATALOG = "org.apache.iceberg.rest.RESTCatalog";
  static final String S3_FILE_IO = "org.apache.iceberg.aws.s3.S3FileIO";

  private final BenchmarkSettings settings;
  private final Catalog catalog;
  private final FileIO io;
  private final FusionApi fusion;

  BenchmarkEnv(BenchmarkSettings settings) {
    this.settings = settings;
    PerfConfig config = settings.config();
    Map<String, String> storage = settings.storageProperties();
    Map<String, String> properties = new HashMap<>(storage);
    properties.put(CatalogProperties.CATALOG_IMPL, REST_CATALOG);
    properties.put(CatalogProperties.URI, config.require("catalog.uri"));
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, config.require("catalog.warehouse"));
    properties.put(CatalogProperties.FILE_IO_IMPL, S3_FILE_IO);
    this.catalog =
        CatalogUtil.buildIcebergCatalog(settings.catalogName(), properties, new Configuration());
    this.io = CatalogUtil.loadFileIO(S3_FILE_IO, storage, new Configuration());
    this.fusion =
        new FusionApi(
            config.require("fusion.url"),
            config.require("fusion.user"),
            config.require("fusion.password"));
  }

  BenchmarkSettings settings() {
    return settings;
  }

  Catalog catalog() {
    return catalog;
  }

  /** Reads and writes the CDC sets. */
  FileIO io() {
    return io;
  }

  FusionApi fusion() {
    return fusion;
  }

  @Override
  public void close() {
    io.close();
    if (catalog instanceof Closeable) {
      try {
        ((Closeable) catalog).close();
      } catch (IOException e) {
        throw new PerfException("Failed to close catalog " + settings.catalogName(), e);
      }
    }
  }
}

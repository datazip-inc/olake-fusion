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

package io.olake.fusion.benchmark;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIO;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Connections of one run: the arms' REST catalogs, object storage and the result files. */
final class BenchmarkEnv implements AutoCloseable {
  static final String S3_FILE_IO = "org.apache.iceberg.aws.s3.S3FileIO";

  private final BenchmarkConfig config;
  private final FileIO io;
  private final Map<Arm, Catalog> catalogs = new HashMap<>();

  BenchmarkEnv(BenchmarkConfig config) {
    this.config = config;
    this.io = CatalogUtil.loadFileIO(S3_FILE_IO, storageProperties(), new Configuration());
  }

  BenchmarkConfig config() {
    return config;
  }

  FileIO io() {
    return io;
  }

  TableIdentifier tableId() {
    return TableIdentifier.parse(config.get("table.name", "tpch.lineitem"));
  }

  Catalog catalog(Arm arm) {
    return catalogs.computeIfAbsent(arm, this::buildCatalog);
  }

  /** The arm's table, or empty when it does not exist (E1, E13). */
  Optional<Table> table(Arm arm) {
    Catalog catalog = catalog(arm);
    return catalog.tableExists(tableId())
        ? Optional.of(catalog.loadTable(tableId()))
        : Optional.empty();
  }

  /** Properties of an Iceberg catalog that uses the arm's REST catalog (also used by Spark). */
  Map<String, String> catalogProperties(Arm arm) {
    Map<String, String> properties = storageProperties();
    properties.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
    properties.put(CatalogProperties.URI, config.require("catalog." + arm.id() + ".uri"));
    String warehouse = config.get("catalog." + arm.id() + ".warehouse");
    if (warehouse != null && !warehouse.isEmpty()) {
      properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse);
    }
    properties.put("cache-enabled", "false");
    return properties;
  }

  /** S3FileIO settings; credentials come from the environment (Kubernetes Secret, E16). */
  Map<String, String> storageProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.FILE_IO_IMPL, S3_FILE_IO);
    String endpoint = config.get("s3.endpoint");
    if (endpoint != null && !endpoint.isEmpty()) {
      properties.put("s3.endpoint", endpoint);
    }
    properties.put("s3.path-style-access", config.get("s3.path-style-access", "false"));
    return properties;
  }

  String runDir() {
    String location = config.get("results.location");
    return location.endsWith("/") ? location.substring(0, location.length() - 1) : location;
  }

  ResultsFile queries(Arm arm) {
    return new ResultsFile(io, runDir() + "/queries-" + arm.id() + ".csv", CsvRows.QUERY_HEADER);
  }

  ResultsFile compactions(Arm arm) {
    return new ResultsFile(
        io, runDir() + "/compactions-" + arm.id() + ".csv", CsvRows.COMPACTION_HEADER);
  }

  /** The run has started once any result file exists (R13). */
  boolean resultsExist() {
    for (Arm arm : Arm.values()) {
      if (ResultsFile.exists(io, queries(arm).path())
          || ResultsFile.exists(io, compactions(arm).path())) {
        return true;
      }
    }
    return false;
  }

  /** Prepared inputs: lineitem.tbl, rf1/set-k.tbl and rf3/set-k.tbl under input.location. */
  String inputPath(String relative) {
    String location = config.get("input.location");
    return (location.endsWith("/") ? location : location + "/") + relative;
  }

  InputSets inputSets() {
    return k -> {
      String rf1 = inputPath("rf1/set-" + k + ".tbl");
      String rf3 = inputPath("rf3/set-" + k + ".tbl");
      if (!ResultsFile.exists(io, rf1) || !ResultsFile.exists(io, rf3)) {
        return Optional.empty();
      }
      return Optional.of(new CdcSet(io.newInputFile(rf1), io.newInputFile(rf3)));
    };
  }

  private Catalog buildCatalog(Arm arm) {
    return CatalogUtil.buildIcebergCatalog(
        "bench_" + arm.id(), catalogProperties(arm), new Configuration());
  }

  @Override
  public void close() {
    io.close();
  }
}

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

import io.olake.fusion.perf.core.PerfConfig;
import io.olake.fusion.perf.core.PerfException;
import org.apache.iceberg.catalog.TableIdentifier;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * The benchmark's settings: {@code config/benchmark.properties} with {@code key=value} overrides
 * from the command line. Every key is listed in that file.
 */
final class BenchmarkSettings {
  /** The table every arm starts from: S0, written by {@code prepare}. */
  static final String S0_TABLE = "lineitem_s0";

  private final Map<String, String> values;
  private final PerfConfig config;

  private BenchmarkSettings(Map<String, String> values) {
    this.values = values;
    this.config = new PerfConfig(values);
  }

  static BenchmarkSettings load(Path file, Map<String, String> overrides) {
    Properties loaded = new Properties();
    try (InputStream in = Files.newInputStream(file)) {
      loaded.load(in);
    } catch (IOException e) {
      throw new PerfException("Failed to read configuration " + file + ": " + e.getMessage(), e);
    }
    Map<String, String> values = new TreeMap<>();
    loaded.stringPropertyNames().forEach(key -> values.put(key, loaded.getProperty(key).trim()));
    values.putAll(overrides);
    return new BenchmarkSettings(values);
  }

  /** Every setting, for result.json. */
  Map<String, String> all() {
    return values;
  }

  PerfConfig config() {
    return config;
  }

  String catalogName() {
    return config.require("catalog.name");
  }

  String namespace() {
    return config.require("namespace");
  }

  TableIdentifier table(Arm arm) {
    return TableIdentifier.of(namespace(), arm.tableName());
  }

  TableIdentifier s0Table() {
    return TableIdentifier.of(namespace(), S0_TABLE);
  }

  /** Where prepare uploads the CDC sets: {@code <input.location>rf1/} and {@code rf3/}. */
  String inputLocation() {
    String location = config.require("input.location");
    return location.endsWith("/") ? location : location + "/";
  }

  long targetSizeBytes() {
    return config.requireLong("target-size-bytes", 1);
  }

  /**
   * Share of dbgen's refresh volume each CDC set uses, in (0, 1]: RF1 inserts and RF3 updates scale
   * alike, so the 40 % / 60 % split holds.
   */
  double cdcShare() {
    double share = Double.parseDouble(config.get("cdc.share", "1"));
    if (!(share > 0 && share <= 1)) {
      throw new PerfException("cdc.share must be in (0, 1], not " + share);
    }
    return share;
  }

  int parallelism() {
    return (int) config.requireLong("parallelism", 1);
  }

  String ingestionCron() {
    return config.require("ingestion.cron");
  }

  String queryCron() {
    return config.require("query.cron");
  }

  /** The Spark arm's compaction cron; empty: never. */
  String sparkCompactionCron() {
    return config.get("compaction.spark.cron", "");
  }

  /** Fusion's cron of {@code type} (minor, major or full); empty: never. */
  String fusionCron(String type) {
    return config.get("fusion." + type.toLowerCase(Locale.ROOT) + ".cron", "");
  }

  /** Options of the Spark arm's rewrite_data_files, as {@code k=v,k=v}. */
  Map<String, String> sparkRewriteOptions() {
    Map<String, String> options = new TreeMap<>();
    for (String pair : config.get("spark.rewrite.options", "").split(",")) {
      if (!pair.isBlank()) {
        int eq = pair.indexOf('=');
        if (eq < 1) {
          throw new PerfException("spark.rewrite.options: expected key=value, got " + pair);
        }
        options.put(pair.substring(0, eq).trim(), pair.substring(eq + 1).trim());
      }
    }
    return options;
  }

  /** The arm's query engine (Spark Connect) for Q1. */
  String queryUrl(Arm arm) {
    return config.require("query." + arm.name().toLowerCase(Locale.ROOT) + ".url");
  }

  /** The Spark arm's long-lived driver (Spark Connect), which runs rewrite_data_files. */
  String sparkArmUrl() {
    return config.require("spark-arm.url");
  }

  /** kubectl against the namespace of the arm's compaction driver and executors. */
  String kubectl(Arm arm) {
    return config.require("k8s." + arm.name().toLowerCase(Locale.ROOT) + ".kubectl");
  }

  /** S3FileIO settings, as the benchmark (on the host) reaches the storage. */
  Map<String, String> storageProperties() {
    return storage(config.require("s3.endpoint"));
  }

  /** S3FileIO settings, as Fusion and the pods on the stack's network reach the storage. */
  Map<String, String> stackStorageProperties() {
    return storage(config.require("s3.stack-endpoint"));
  }

  private Map<String, String> storage(String endpoint) {
    Map<String, String> properties = new HashMap<>();
    properties.put("s3.endpoint", endpoint);
    properties.put("s3.path-style-access", "true");
    properties.put("s3.access-key-id", config.require("s3.access-key-id"));
    properties.put("s3.secret-access-key", config.require("s3.secret-access-key"));
    properties.put("client.region", config.require("s3.region"));
    return properties;
  }
}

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

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.parser.CronParser;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** The run configuration shared by all modes (D-5). */
public final class BenchmarkConfig {
  /** Keys every mode needs; Fusion-arm crons are optional (empty means never). */
  private static final List<String> REQUIRED =
      List.of(
          "run.id",
          "results.location",
          "input.location",
          "catalog.spark.uri",
          "catalog.fusion.uri",
          "ingestion.cron",
          "query.cron",
          "compaction.spark.cron");

  /** Optional keys that must be positive whole numbers when set (E12). */
  private static final List<String> POSITIVE_NUMBERS =
      List.of("fusion.target-size-bytes", "stop.timeout-seconds", "stop.fusion-timeout-seconds");

  private static final CronParser UNIX_CRON =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX));

  private final Map<String, String> properties;

  private BenchmarkConfig(Map<String, String> properties) {
    this.properties = Map.copyOf(properties);
  }

  /** Checks and parses the configuration; fails naming the first missing or invalid key (E12). */
  public static BenchmarkConfig parse(Map<String, String> properties) {
    for (String key : REQUIRED) {
      String value = properties.get(key);
      if (value == null || value.isBlank()) {
        throw new BenchmarkException("Missing configuration key: " + key);
      }
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      if (entry.getKey().endsWith(".cron") && !entry.getValue().isEmpty()) {
        checkCron(entry.getKey(), entry.getValue());
      }
    }
    for (String key : POSITIVE_NUMBERS) {
      String value = properties.get(key);
      if (value != null && !value.isEmpty()) {
        positiveLong(key, value);
      }
    }
    String duration = properties.get("run.duration");
    if (duration != null && !duration.isEmpty()) {
      RunDuration.parse(duration);
    }
    return new BenchmarkConfig(properties);
  }

  /** Reads a .properties file (D-5) and checks it. */
  public static BenchmarkConfig load(Path file) {
    Properties loaded = new Properties();
    try (InputStream in = Files.newInputStream(file)) {
      loaded.load(in);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read configuration " + file, e);
    }
    Map<String, String> properties = new HashMap<>();
    loaded
        .stringPropertyNames()
        .forEach(key -> properties.put(key, loaded.getProperty(key).trim()));
    return parse(properties);
  }

  public String get(String key) {
    return properties.get(key);
  }

  public String get(String key, String defaultValue) {
    String value = properties.get(key);
    return value == null || value.isEmpty() ? defaultValue : value;
  }

  /** A positive whole number, or the default when the key is not set. */
  public long getLong(String key, long defaultValue) {
    String value = get(key);
    return value == null || value.isEmpty() ? defaultValue : positiveLong(key, value);
  }

  private static long positiveLong(String key, String value) {
    try {
      long number = Long.parseLong(value.trim());
      if (number > 0) {
        return number;
      }
    } catch (NumberFormatException e) {
      // reported below with the key
    }
    throw new BenchmarkException(
        "Invalid value for " + key + ": '" + value + "' (a positive whole number)");
  }

  /** A key only some modes need; fails naming it when missing (E12). */
  public String require(String key) {
    String value = properties.get(key);
    if (value == null || value.isBlank()) {
      throw new BenchmarkException("Missing configuration key: " + key);
    }
    return value;
  }

  /** Keys under a prefix, with the prefix removed, for example the Spark settings of a mode. */
  public Map<String, String> withPrefix(String prefix) {
    Map<String, String> selected = new HashMap<>();
    properties.forEach(
        (key, value) -> {
          if (key.startsWith(prefix)) {
            selected.put(key.substring(prefix.length()), value);
          }
        });
    return selected;
  }

  /** The whole configuration as text, for the report (R10). */
  public String describe() {
    StringBuilder text = new StringBuilder();
    properties.keySet().stream()
        .sorted()
        .forEach(key -> text.append(key).append('=').append(properties.get(key)).append('\n'));
    return text.toString();
  }

  /** Crons use the 5-field Unix format, parsed the same way Fusion parses its crons. */
  private static void checkCron(String key, String cron) {
    try {
      UNIX_CRON.parse(cron).validate();
    } catch (IllegalArgumentException e) {
      throw new BenchmarkException(
          "Invalid cron for " + key + ": '" + cron + "' (" + e.getMessage() + ")");
    }
  }
}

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

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * One properties file shared by every driver. Each driver reads its own key prefix; the core reads
 * only the connection keys (catalog, storage, Fusion, table).
 */
public final class PerfConfig {
  private final Map<String, String> properties;

  public PerfConfig(Map<String, String> properties) {
    this.properties = Map.copyOf(properties);
  }

  /** Reads a .properties file; values are trimmed. */
  public static PerfConfig load(Path file) {
    Properties loaded = new Properties();
    try (InputStream in = Files.newInputStream(file)) {
      loaded.load(in);
    } catch (IOException e) {
      throw new PerfException("Failed to read configuration " + file + ": " + e.getMessage(), e);
    }
    Map<String, String> properties = new HashMap<>();
    loaded
        .stringPropertyNames()
        .forEach(key -> properties.put(key, loaded.getProperty(key).trim()));
    return new PerfConfig(properties);
  }

  /** The value, or the default when the key is missing or empty. */
  public String get(String key, String defaultValue) {
    String value = properties.get(key);
    return value == null || value.isEmpty() ? defaultValue : value;
  }

  /** The value; fails naming the key when it is missing or empty. */
  public String require(String key) {
    String value = properties.get(key);
    if (value == null || value.isEmpty()) {
      throw new PerfException("Missing configuration key: " + key);
    }
    return value;
  }

  /** A whole number of at least {@code min}; fails naming the key otherwise. */
  public long requireLong(String key, long min) {
    String value = require(key);
    try {
      long number = Long.parseLong(value);
      if (number >= min) {
        return number;
      }
    } catch (NumberFormatException e) {
      // reported below with the key
    }
    throw new PerfException(
        "Invalid value for " + key + ": '" + value + "' (a whole number of at least " + min + ")");
  }

  /** A positive duration written as a whole number and a unit: s, m or h (for example 30m). */
  public Duration requireDuration(String key) {
    String value = require(key);
    if (value.length() > 1) {
      String unit = value.substring(value.length() - 1);
      try {
        long amount = Long.parseLong(value.substring(0, value.length() - 1));
        if (amount > 0) {
          switch (unit) {
            case "s":
              return Duration.ofSeconds(amount);
            case "m":
              return Duration.ofMinutes(amount);
            case "h":
              return Duration.ofHours(amount);
            default:
              break;
          }
        }
      } catch (NumberFormatException e) {
        // reported below with the key
      }
    }
    throw new PerfException(
        "Invalid value for " + key + ": '" + value + "' (a duration such as 90s, 30m or 2h)");
  }

  /** A number above zero; fails naming the key otherwise. */
  public double requirePositiveDouble(String key) {
    String value = require(key);
    try {
      double number = Double.parseDouble(value);
      if (number > 0) {
        return number;
      }
    } catch (NumberFormatException e) {
      // reported below with the key
    }
    throw new PerfException("Invalid value for " + key + ": '" + value + "' (a number above 0)");
  }
}

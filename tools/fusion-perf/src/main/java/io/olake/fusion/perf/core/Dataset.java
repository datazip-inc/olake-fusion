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

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.util.PropertyUtil;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * A pre-built table at Sn, stored once and never written again, and its description file {@code
 * dataset.json}. Runs register their own table on top of it (see {@link RunTable}).
 */
public final class Dataset {
  public static final String FILE_NAME = "dataset.json";

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String INTEGRITY = "integrity of setup failed: ";

  private final String id;
  private final Workload workload;
  private final long targetFileSizeBytes;
  private final int formatVersion;
  private final String toolCommit;
  private final String generator;
  private final String snMetadataLocation;
  private final long snSnapshotId;
  private final long s0SnapshotId;
  private final Map<String, String> snapshotTotals;

  private Dataset(
      String id,
      Workload workload,
      long targetFileSizeBytes,
      int formatVersion,
      String toolCommit,
      String generator,
      String snMetadataLocation,
      long snSnapshotId,
      long s0SnapshotId,
      Map<String, String> snapshotTotals) {
    this.id = id;
    this.workload = workload;
    this.targetFileSizeBytes = targetFileSizeBytes;
    this.formatVersion = formatVersion;
    this.toolCommit = toolCommit;
    this.generator = generator;
    this.snMetadataLocation = snMetadataLocation;
    this.snSnapshotId = snSnapshotId;
    this.s0SnapshotId = s0SnapshotId;
    this.snapshotTotals = Map.copyOf(snapshotTotals);
  }

  /** The dataset's directory under {@code root}: {@code <root>/<id>/}. */
  public static String location(String root, String id) {
    return (root.endsWith("/") ? root : root + "/") + id + "/";
  }

  /**
   * Describes a freshly built table whose current snapshot is Sn.
   *
   * @throws PerfException when Sn is not the table's current snapshot
   */
  public static Dataset describe(
      String id,
      Workload workload,
      String toolCommit,
      String generator,
      Table table,
      long snSnapshotId,
      long s0SnapshotId) {
    table.refresh();
    Snapshot current = table.currentSnapshot();
    if (current == null || current.snapshotId() != snSnapshotId) {
      throw new PerfException(
          table.name() + ": Sn " + snSnapshotId + " is not the current snapshot");
    }
    Map<String, String> totals = new LinkedHashMap<>();
    current.summary().entrySet().stream()
        .filter(entry -> entry.getKey().startsWith("total-"))
        .forEach(entry -> totals.put(entry.getKey(), entry.getValue()));
    return new Dataset(
        id,
        workload,
        PropertyUtil.propertyAsLong(
            table.properties(),
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT),
        ((HasTableOperations) table).operations().current().formatVersion(),
        toolCommit,
        generator,
        ((HasTableOperations) table).operations().current().metadataFileLocation(),
        snSnapshotId,
        s0SnapshotId,
        totals);
  }

  /**
   * Reads {@code dataset.json}.
   *
   * @throws PerfException when the file is missing or unreadable
   */
  public static Dataset read(FileIO io, String location) {
    InputFile file = io.newInputFile(location);
    if (!file.exists()) {
      throw new PerfException(INTEGRITY + location + " does not exist");
    }
    try (InputStream in = file.newStream()) {
      JsonNode root = MAPPER.readTree(in);
      Map<String, String> totals = new LinkedHashMap<>();
      root.path("snapshotTotals")
          .fields()
          .forEachRemaining(field -> totals.put(field.getKey(), field.getValue().asText()));
      return new Dataset(
          text(root, "id"),
          new Workload(
              number(root, "sf").asDouble(),
              number(root, "sets").asInt(),
              number(root, "cdcMix").asDouble()),
          number(root, "targetFileSizeBytes").asLong(),
          number(root, "formatVersion").asInt(),
          text(root, "toolCommit"),
          text(root, "generator"),
          text(root, "snMetadataLocation"),
          number(root, "snSnapshotId").asLong(),
          number(root, "s0SnapshotId").asLong(),
          totals);
    } catch (IOException | RuntimeIOException e) {
      throw new PerfException("Failed to read " + location + ": " + e.getMessage(), e);
    }
  }

  /** Writes {@code dataset.json}, replacing an existing one. */
  public void write(FileIO io, String location) {
    ObjectNode root =
        MAPPER
            .createObjectNode()
            .put("id", id)
            .put("sf", workload.scaleFactor())
            .put("sets", workload.sets())
            .put("cdcMix", workload.cdcMix())
            .put("targetFileSizeBytes", targetFileSizeBytes)
            .put("formatVersion", formatVersion)
            .put("toolCommit", toolCommit)
            .put("generator", generator)
            .put("snMetadataLocation", snMetadataLocation)
            .put("snSnapshotId", snSnapshotId)
            .put("s0SnapshotId", s0SnapshotId);
    ObjectNode totals = root.putObject("snapshotTotals");
    snapshotTotals.forEach(totals::put);
    OutputFile file = io.newOutputFile(location);
    try (PositionOutputStream out = file.createOrOverwrite()) {
      out.write(MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(root));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write " + location, e);
    }
  }

  /**
   * The integrity check: Sn exists, is the current snapshot of {@code snMetadataLocation}, and
   * every file it references exists. Reads only; nothing is registered or written.
   *
   * @throws PerfException starting with "integrity of setup failed" naming what is missing
   */
  public void verify(FileIO io) {
    try {
      if (!io.newInputFile(snMetadataLocation).exists()) {
        throw new PerfException(INTEGRITY + snMetadataLocation + " does not exist");
      }
      Table table = new BaseTable(new StaticTableOperations(snMetadataLocation, io), id);
      Snapshot sn = table.snapshot(snSnapshotId);
      if (sn == null) {
        throw new PerfException(
            INTEGRITY + "snapshot " + snSnapshotId + " not found in " + snMetadataLocation);
      }
      Snapshot current = table.currentSnapshot();
      if (current == null || current.snapshotId() != snSnapshotId) {
        throw new PerfException(
            INTEGRITY
                + "snapshot "
                + snSnapshotId
                + " is not the current snapshot of "
                + snMetadataLocation
                + " (current: "
                + (current == null ? "none" : current.snapshotId())
                + ")");
      }
      requireExists(io, sn.manifestListLocation());
      for (ManifestFile manifest : sn.allManifests(io)) {
        requireExists(io, manifest.path());
      }
      Set<String> checked = new HashSet<>();
      try (CloseableIterable<FileScanTask> tasks =
          table.newScan().useSnapshot(sn.snapshotId()).planFiles()) {
        for (FileScanTask task : tasks) {
          requireExists(io, task.file(), checked);
          for (ContentFile<?> delete : task.deletes()) {
            requireExists(io, delete, checked);
          }
        }
      }
    } catch (NotFoundException | RuntimeIOException e) {
      throw new PerfException(INTEGRITY + e.getMessage(), e);
    } catch (IOException e) {
      throw new PerfException("Failed to read " + snMetadataLocation + ": " + e.getMessage(), e);
    }
  }

  public String id() {
    return id;
  }

  public Workload workload() {
    return workload;
  }

  public String snMetadataLocation() {
    return snMetadataLocation;
  }

  public long snSnapshotId() {
    return snSnapshotId;
  }

  private static void requireExists(FileIO io, ContentFile<?> file, Set<String> checked) {
    String path = file.path().toString();
    if (checked.add(path)) {
      requireExists(io, path);
    }
  }

  private static void requireExists(FileIO io, String path) {
    if (!io.newInputFile(path).exists()) {
      throw new PerfException(INTEGRITY + "file " + path + " does not exist");
    }
  }

  private static String text(JsonNode root, String field) {
    JsonNode node = root.get(field);
    if (node == null || !node.isTextual()) {
      throw new PerfException(INTEGRITY + FILE_NAME + " has no text field " + field);
    }
    return node.asText();
  }

  private static JsonNode number(JsonNode root, String field) {
    JsonNode node = root.get(field);
    if (node == null || !node.isNumber()) {
      throw new PerfException(INTEGRITY + FILE_NAME + " has no number field " + field);
    }
    return node;
  }
}

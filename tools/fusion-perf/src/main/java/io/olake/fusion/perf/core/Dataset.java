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

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;

import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * A pre-built table at Sn, written once by {@code scripts/build_dataset.sh} and named by its Sn
 * metadata file and Sn snapshot id (repository variables {@code PERF_DATASET_METADATA} and {@code
 * PERF_DATASET_SNAPSHOT_ID}). Runs register their own table on top of it (see {@link RunTable}).
 */
public final class Dataset {
  private static final String INTEGRITY = "integrity of setup failed: ";

  private final String snMetadataLocation;
  private final long snSnapshotId;

  public Dataset(String snMetadataLocation, long snSnapshotId) {
    this.snMetadataLocation = snMetadataLocation;
    this.snSnapshotId = snSnapshotId;
  }

  /**
   * The integrity check: the Sn metadata file exists, Sn is its current snapshot, Fusion's
   * maintenance is off on the table, and every file Sn references exists. Reads only; nothing is
   * registered or written.
   *
   * @throws PerfException starting with "integrity of setup failed" naming what is wrong
   */
  public void verify(FileIO io) {
    try {
      if (!io.newInputFile(snMetadataLocation).exists()) {
        throw new PerfException(INTEGRITY + snMetadataLocation + " does not exist");
      }
      Table table =
          new BaseTable(new StaticTableOperations(snMetadataLocation, io), snMetadataLocation);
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
      // Runs commit under the dataset's location; maintenance there could delete its files.
      for (Map.Entry<String, String> property : TableSetup.MAINTENANCE_OFF.entrySet()) {
        if (!property.getValue().equals(table.properties().get(property.getKey()))) {
          throw new PerfException(
              INTEGRITY
                  + snMetadataLocation
                  + " does not set "
                  + property.getKey()
                  + "="
                  + property.getValue());
        }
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
}

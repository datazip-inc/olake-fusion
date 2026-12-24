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

import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One run's table on top of a {@link Dataset}: registered from the dataset's Sn metadata, so Fusion
 * reads the dataset's files as it does for any table. With a run location, the run's new data and
 * metadata files go there instead of under the dataset's location, so they can be deleted after the
 * run without touching the dataset. The dataset's Sn metadata file is never changed, so every run
 * registers from the same Sn.
 */
public final class RunTable {
  private static final Logger LOG = LoggerFactory.getLogger(RunTable.class);

  private RunTable() {}

  /** Registers {@code id} at the dataset's Sn. */
  public static Table register(Catalog catalog, TableIdentifier id, Dataset dataset) {
    createNamespaceIfMissing(catalog, id);
    Table table = catalog.registerTable(id, dataset.snMetadataLocation());
    LOG.info(
        "{}: registered from {} at snapshot {}",
        table.name(),
        dataset.snMetadataLocation(),
        dataset.snSnapshotId());
    return table;
  }

  /** Makes the table write its new data and metadata files under {@code location}. */
  public static void writeTo(Table table, String location) {
    table
        .updateProperties()
        .set(TableProperties.WRITE_DATA_LOCATION, location + "data")
        .set(TableProperties.WRITE_METADATA_LOCATION, location + "metadata")
        .commit();
    LOG.info("{}: writes its files under {}", table.name(), location);
  }

  /**
   * Deletes everything under the run's location. A failure is logged, not thrown: it does not
   * change the run's result.
   */
  public static void deleteRunFiles(FileIO io, String location) {
    if (!(io instanceof SupportsPrefixOperations)) {
      LOG.warn("Cannot delete {}: {} has no prefix delete", location, io.getClass().getName());
      return;
    }
    try {
      ((SupportsPrefixOperations) io).deletePrefix(location);
      LOG.info("Deleted the run's files under {}", location);
    } catch (RuntimeException e) {
      LOG.warn("Failed to delete the run's files under {}: {}", location, e.getMessage());
    }
  }

  /** Creates the table's namespace when the catalog has namespaces and it is missing. */
  private static void createNamespaceIfMissing(Catalog catalog, TableIdentifier id) {
    if (catalog instanceof SupportsNamespaces
        && !((SupportsNamespaces) catalog).namespaceExists(id.namespace())) {
      ((SupportsNamespaces) catalog).createNamespace(id.namespace());
    }
  }

  /**
   * Rolls the table back to Sn after the run. A failure is logged, not thrown: it does not change
   * the run's result, and the next run registers from the dataset's Sn metadata anyway.
   */
  public static void rollBackToSn(Table table, Dataset dataset) {
    try {
      Snapshots.rollbackTo(table, dataset.snSnapshotId());
    } catch (RuntimeException e) {
      LOG.warn(
          "{}: failed to roll back to snapshot {}: {}",
          table.name(),
          dataset.snSnapshotId(),
          e.getMessage());
    }
  }
}

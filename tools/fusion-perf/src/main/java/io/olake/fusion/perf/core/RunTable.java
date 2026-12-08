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
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One run's table on top of a {@link Dataset}: registered from the dataset's Sn metadata, with
 * every new file (compaction output, commit and rollback metadata) under the run's own prefix, so
 * the dataset is only read.
 */
public final class RunTable {
  private static final Logger LOG = LoggerFactory.getLogger(RunTable.class);

  private RunTable() {}

  /**
   * Registers {@code id} at the dataset's Sn and redirects its writes to {@code runPrefix}.
   *
   * @param runPrefix the run's directory, ending in "/"
   */
  public static Table register(
      Catalog catalog, TableIdentifier id, Dataset dataset, String runPrefix) {
    TableSetup.createNamespaceIfMissing(catalog, id);
    Table table = catalog.registerTable(id, dataset.snMetadataLocation());
    UpdateProperties update =
        table
            .updateProperties()
            .set(TableProperties.WRITE_DATA_LOCATION, runPrefix + "data")
            .set(TableProperties.WRITE_METADATA_LOCATION, runPrefix + "metadata");
    TableSetup.MAINTENANCE_OFF.forEach(update::set);
    update.commit();
    LOG.info(
        "{}: registered from dataset {} at snapshot {}; writes go to {}",
        table.name(),
        dataset.id(),
        dataset.snSnapshotId(),
        runPrefix);
    return table;
  }

  /**
   * Drops the run's table (its files stay) and deletes the run's prefix. A failure is logged, not
   * thrown: it does not change the run's result, and the bucket's lifecycle rule removes leftovers.
   */
  public static void cleanUp(Catalog catalog, FileIO io, TableIdentifier id, String runPrefix) {
    try {
      catalog.dropTable(id, false);
    } catch (RuntimeException e) {
      LOG.warn("{}: failed to drop the run table: {}", id, e.getMessage());
    }
    if (!(io instanceof SupportsPrefixOperations)) {
      LOG.warn(
          "{}: {} cannot delete by prefix; {} is left", id, io.getClass().getName(), runPrefix);
      return;
    }
    try {
      ((SupportsPrefixOperations) io).deletePrefix(runPrefix);
      LOG.info("{}: deleted {}", id, runPrefix);
    } catch (RuntimeException e) {
      LOG.warn("{}: failed to delete {}: {}", id, runPrefix, e.getMessage());
    }
  }
}

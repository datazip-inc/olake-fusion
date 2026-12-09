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

import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.Map;

/** Table properties and the namespace a run's table needs. */
public final class TableSetup {
  /**
   * Fusion's maintenance off: snapshot expiry and orphan cleaning could delete files a dataset
   * needs, and dangling delete cleaning commits its own snapshots, so the only commits after Sn are
   * the measured run's. {@code scripts/build_dataset.sh} sets them on the dataset (BuildDataset
   * keeps its own copy); {@link Dataset#verify} refuses a dataset without them.
   */
  public static final Map<String, String> MAINTENANCE_OFF =
      Map.of(
          "snapshot-expire.enabled", "false",
          "clean-orphan-file.enabled", "false",
          "clean-dangling-delete-files.enabled", "false",
          "data-expire.enabled", "false");

  private TableSetup() {}

  /** Creates the table's namespace when the catalog has namespaces and it is missing. */
  public static void createNamespaceIfMissing(Catalog catalog, TableIdentifier id) {
    if (catalog instanceof SupportsNamespaces
        && !((SupportsNamespaces) catalog).namespaceExists(id.namespace())) {
      ((SupportsNamespaces) catalog).createNamespace(id.namespace());
    }
  }
}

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

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.HashMap;
import java.util.Map;

/** Creates the unpartitioned, format v2 TPC-H lineitem table. */
public final class TableSetup {
  private TableSetup() {}

  /**
   * Returns the table, creating its namespace and the table when missing.
   *
   * @param properties extra table properties set at creation only
   */
  public static Table createIfMissing(
      Catalog catalog, TableIdentifier id, Map<String, String> properties) {
    if (catalog instanceof SupportsNamespaces
        && !((SupportsNamespaces) catalog).namespaceExists(id.namespace())) {
      ((SupportsNamespaces) catalog).createNamespace(id.namespace());
    }
    if (!catalog.tableExists(id)) {
      Map<String, String> all = new HashMap<>(properties);
      all.put(TableProperties.FORMAT_VERSION, "2");
      catalog.createTable(id, Lineitem.SCHEMA, PartitionSpec.unpartitioned(), all);
    }
    return catalog.loadTable(id);
  }
}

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

package io.olake.fusion.server.table;

import io.olake.fusion.TableFormat;
import io.olake.fusion.TableRuntime;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * The table runtimes of the current table service, for the dashboard. They are read from memory, so
 * no table metadata is loaded per request. The table service is created after the REST server and
 * replaced when leadership changes, so it is looked up on every call.
 */
public class TableRuntimeProvider {
  private final Supplier<TableService> tableService;

  public TableRuntimeProvider(Supplier<TableService> tableService) {
    this.tableService = tableService;
  }

  /** The table's runtime; null when it is unknown or the table service is not running. */
  public DefaultTableRuntime getRuntime(long tableId) {
    TableService service = tableService.get();
    TableRuntime runtime = service == null ? null : service.getRuntime(tableId);
    return runtime instanceof DefaultTableRuntime ? (DefaultTableRuntime) runtime : null;
  }

  /**
   * The runtimes of the Iceberg tables in the given catalogs; null or empty means every catalog.
   */
  public List<DefaultTableRuntime> listIcebergRuntimes(Collection<String> catalogs) {
    TableService service = tableService.get();
    if (service == null) {
      return Collections.emptyList();
    }
    return service.listRuntimes().stream()
        .filter(r -> r instanceof DefaultTableRuntime)
        .filter(r -> TableFormat.ICEBERG.equals(r.getFormat()))
        .filter(
            r ->
                catalogs == null
                    || catalogs.isEmpty()
                    || catalogs.contains(r.getTableIdentifier().getCatalog()))
        .map(r -> (DefaultTableRuntime) r)
        .collect(Collectors.toList());
  }
}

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

/**
 * Fusion cannot list its tables right now: the table service is not running (the server is still
 * starting, is not the leader, or is stopping). The dashboard answers HTTP 503, so the UI shows an
 * error with Retry instead of an empty list.
 */
public class TableServiceUnavailableException extends RuntimeException {
  public TableServiceUnavailableException() {
    super("Fusion's tables are not available right now; try again shortly");
  }
}

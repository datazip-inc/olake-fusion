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

import org.apache.iceberg.io.InputFile;

/**
 * One prepared CDC set: RF1 lineitem rows to insert and RF3 keys, (l_orderkey, l_linenumber) pairs,
 * to update.
 */
public final class CdcSet {
  private final InputFile rf1Rows;
  private final InputFile rf3Keys;

  public CdcSet(InputFile rf1Rows, InputFile rf3Keys) {
    this.rf1Rows = rf1Rows;
    this.rf3Keys = rf3Keys;
  }

  public InputFile rf1Rows() {
    return rf1Rows;
  }

  public InputFile rf3Keys() {
    return rf3Keys;
  }
}

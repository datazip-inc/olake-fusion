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

package io.olake.fusion.server.persistence;

/** One row of {@code table_health_partition}: a partition's data files, small and medium. */
public class HealthPartitionRow {
  private String partitionKey;
  private int dataFiles;
  private int smallFiles;
  private int mediumFiles;

  public HealthPartitionRow() {}

  public HealthPartitionRow(String partitionKey, int dataFiles, int smallFiles, int mediumFiles) {
    this.partitionKey = partitionKey;
    this.dataFiles = dataFiles;
    this.smallFiles = smallFiles;
    this.mediumFiles = mediumFiles;
  }

  public String getPartitionKey() {
    return partitionKey;
  }

  public void setPartitionKey(String partitionKey) {
    this.partitionKey = partitionKey;
  }

  public int getDataFiles() {
    return dataFiles;
  }

  public void setDataFiles(int dataFiles) {
    this.dataFiles = dataFiles;
  }

  public int getSmallFiles() {
    return smallFiles;
  }

  public void setSmallFiles(int smallFiles) {
    this.smallFiles = smallFiles;
  }

  public int getMediumFiles() {
    return mediumFiles;
  }

  public void setMediumFiles(int mediumFiles) {
    this.mediumFiles = mediumFiles;
  }
}

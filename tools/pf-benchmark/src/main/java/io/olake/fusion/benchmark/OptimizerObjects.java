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

package io.olake.fusion.benchmark;

/**
 * The Helm Fusion optimizer's Deployment and ConfigMap as read from the cluster; a JSON value is
 * null when the object was not found.
 */
public final class OptimizerObjects {
  private final String namespace;
  private final String deploymentName;
  private final String deploymentJson;
  private final String configMapName;
  private final String configMapJson;

  public OptimizerObjects(
      String namespace,
      String deploymentName,
      String deploymentJson,
      String configMapName,
      String configMapJson) {
    this.namespace = namespace;
    this.deploymentName = deploymentName;
    this.deploymentJson = deploymentJson;
    this.configMapName = configMapName;
    this.configMapJson = configMapJson;
  }

  public String namespace() {
    return namespace;
  }

  public String deploymentName() {
    return deploymentName;
  }

  public String deploymentJson() {
    return deploymentJson;
  }

  public String configMapName() {
    return configMapName;
  }

  public String configMapJson() {
    return configMapJson;
  }
}

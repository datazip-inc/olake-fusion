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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds both arms' compaction resources from the cluster and runs the gate (R14): from --check on
 * the operator's machine, and at the start of every Spark arm --compaction inside its pod.
 */
final class ResourceCheckMode {
  private static final Logger LOG = LoggerFactory.getLogger(ResourceCheckMode.class);

  /** The Spark arm's compaction CronJob in the benchmark manifests (k8s/). */
  static final String COMPACTION_CRONJOB = "compaction-spark";

  private ResourceCheckMode() {}

  static void require(BenchmarkConfig config, Kubectl kubectl) {
    KubernetesReader reader = KubernetesReader.create(kubectl);
    String fusionNamespace = config.require("fusion.kubernetes.namespace");
    String deployment = config.get("fusion.optimizer.deployment", "olake-fusion-optimizer");
    String configMap = config.get("fusion.optimizer.configmap", deployment + "-config");
    OptimizerObjects optimizer =
        new OptimizerObjects(
            fusionNamespace,
            deployment,
            reader.get(KubernetesReader.deployment(fusionNamespace, deployment)),
            configMap,
            reader.get(KubernetesReader.configMap(fusionNamespace, configMap)));

    String benchmarkNamespace = benchmarkNamespace(config);
    String cronJob = reader.get(KubernetesReader.cronJob(benchmarkNamespace, COMPACTION_CRONJOB));
    if (cronJob == null) {
      throw new BenchmarkException(
          "CronJob " + COMPACTION_CRONJOB + " not found in namespace " + benchmarkNamespace);
    }
    Map<String, String> podResources = new HashMap<>();
    OptimizerResources.putPodResources(
        podResources,
        OptimizerResources.parse(cronJob)
            .path("spec")
            .path("jobTemplate")
            .path("spec")
            .path("template")
            .path("spec")
            .path("containers")
            .path(0)
            .path("resources"));
    ResourceGate.require(
        optimizer,
        SparkArmResources.read(config.withPrefix(SparkSessions.COMPACTION_PREFIX), podResources));
    LOG.info("Compaction resources match the Fusion optimizer {}/{}", fusionNamespace, deployment);
  }

  /**
   * --check: the gate, then resumes the benchmark CronJobs, which the manifests create suspended.
   */
  static void checkAndStart(BenchmarkConfig config) {
    Kubectl kubectl = new Kubectl(benchmarkNamespace(config));
    require(config, kubectl);
    List<String> cronJobs =
        Kubectl.lines(kubectl.run("get", "cronjob", "-l", Kubectl.SELECTOR, "-o", "name"));
    for (String cronJob : cronJobs) {
      kubectl.run("patch", cronJob, "-p", "{\"spec\":{\"suspend\":false}}");
    }
    kubectl.run("scale", "deployment", "-l", Kubectl.SELECTOR, "--replicas=1");
    LOG.info("Benchmark started: resumed {} and the query pods", cronJobs);
  }

  /**
   * In client mode spark.driver.memory cannot resize the running JVM; spark-submit turns it into
   * -Xmx for the Fusion optimizer, so the Spark arm's JVM must have been started with the same
   * -Xmx.
   */
  static void requireDriverHeap(BenchmarkConfig config) {
    String driverMemory = config.get(SparkSessions.COMPACTION_PREFIX + "driver.memory");
    String xmx = null;
    for (String argument : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
      if (argument.startsWith("-Xmx")) {
        xmx = argument.substring("-Xmx".length());
      }
    }
    if (driverMemory != null && !driverMemory.equalsIgnoreCase(String.valueOf(xmx))) {
      throw new BenchmarkException(
          "Driver JVM heap -Xmx"
              + xmx
              + " differs from compaction.spark.driver.memory="
              + driverMemory
              + "; start the compaction JVM with -Xmx"
              + driverMemory);
    }
  }

  static String benchmarkNamespace(BenchmarkConfig config) {
    return config.get("kubernetes.namespace", "pf-benchmark");
  }
}

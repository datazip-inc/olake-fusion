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

package io.olake.fusion.it.harness;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * kubectl on the stack's Kind cluster, run inside its control-plane node: what an operator does to
 * the optimizer Deployment, {@code docker/spark-optimizer.yaml} on the Docker stack and the
 * OLake-Helm chart's on the Helm stack (release {@code olake}).
 */
public final class Kube {
  /** Namespace of the optimizer and its Spark executors. */
  public static final String NAMESPACE = Env.helm() ? "fusion" : "spark";

  public static final String OPTIMIZER_DEPLOYMENT =
      Env.helm() ? "olake-fusion-optimizer" : "fusion-optimizer";

  /** Label selector of the optimizer Deployment's pods. */
  public static final String OPTIMIZER_PODS =
      Env.helm()
          ? "app.kubernetes.io/instance=olake,app.kubernetes.io/component=fusion-optimizer"
          : "app=fusion-optimizer";

  /**
   * Label selector of the optimizer's Spark executor pods. Spark sets {@code spark-role} on every
   * pod it creates, on both stacks.
   */
  public static final String EXECUTOR_PODS = "spark-role=executor";

  /**
   * Resource id the optimizer Deployment registers with ({@code -id}), which Fusion serves as the
   * optimizer's job id.
   */
  public static final String OPTIMIZER_JOB_ID =
      Env.helm() ? "olake-fusion-optimizer" : "fusion-optimizer";

  /** Label selector every node carries. */
  private static final String ALL_NODES = "kubernetes.io/hostname";

  private static final Duration TIMEOUT = Duration.ofMinutes(3);

  private Kube() {}

  /** Runs {@code kubectl -n <NAMESPACE> <args>} and returns its output. */
  public static String kubectl(String... args) {
    List<String> command =
        new ArrayList<>(
            List.of(
                "exec",
                Env.KIND_NODE,
                "kubectl",
                "--kubeconfig",
                "/etc/kubernetes/admin.conf",
                "-n",
                NAMESPACE));
    command.addAll(Arrays.asList(args));
    return Docker.run(TIMEOUT, command.toArray(new String[0]));
  }

  /** Kills the pods matching {@code selector} at once, without a graceful shutdown. */
  public static void deletePodsNow(String selector) {
    kubectl("delete", "pod", "-l", selector, "--grace-period=0", "--force");
  }

  public static void scale(String deployment, int replicas) {
    kubectl("scale", "deployment", deployment, "--replicas=" + replicas);
  }

  /**
   * Sets the memory request and limit of every container of {@code deployment}, as an operator does
   * in the Deployment's resources: Kubernetes rolls out new pods with it.
   */
  public static void setMemory(String deployment, String quantity) {
    kubectl(
        "set",
        "resources",
        "deployment/" + deployment,
        "--requests=memory=" + quantity,
        "--limits=memory=" + quantity);
  }

  /** Rolls {@code deployment} back to its previous revision. */
  public static void rolloutUndo(String deployment) {
    kubectl("rollout", "undo", "deployment/" + deployment);
  }

  /**
   * Why the containers of the pods matching {@code selector} last terminated (for example {@code
   * OOMKilled}), one entry per container that was restarted.
   */
  public static List<String> lastTerminationReasons(String selector) {
    String out =
        kubectl(
            "get",
            "pod",
            "-l",
            selector,
            "-o",
            "jsonpath={range .items[*].status.containerStatuses[*]}"
                + "{.lastState.terminated.reason}{\"\\n\"}{end}");
    return Arrays.stream(out.split("\\R"))
        .map(String::trim)
        .filter(reason -> !reason.isEmpty())
        .collect(Collectors.toList());
  }

  /**
   * Marks every node of the cluster unschedulable: running pods keep running, new pods stay Pending
   * until {@link #uncordonNodes}.
   */
  public static void cordonNodes() {
    kubectl("cordon", "-l", ALL_NODES);
  }

  /** Makes every node of the cluster schedulable again. */
  public static void uncordonNodes() {
    kubectl("uncordon", "-l", ALL_NODES);
  }

  /** Waits until every replica of {@code deployment} is updated and available. */
  public static void rolloutStatus(String deployment) {
    kubectl(
        "rollout", "status", "deployment/" + deployment, "--timeout=" + TIMEOUT.toSeconds() + "s");
  }
}

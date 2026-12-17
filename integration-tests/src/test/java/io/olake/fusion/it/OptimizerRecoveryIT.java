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

package io.olake.fusion.it;

import static io.olake.fusion.it.Contract.OptimizingType.FULL;
import static io.olake.fusion.it.Contract.ProcessStatus.FAILED;
import static io.olake.fusion.it.Contract.ProcessStatus.RUNNING;
import static io.olake.fusion.it.Contract.ProcessStatus.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import io.olake.fusion.it.Contract.Fields;
import io.olake.fusion.it.Contract.Names;
import io.olake.fusion.it.harness.Await;
import io.olake.fusion.it.harness.Env;
import io.olake.fusion.it.harness.Fusion;
import io.olake.fusion.it.harness.Json;
import io.olake.fusion.it.harness.Kube;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Isolated;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * The optimizer is a Kubernetes Deployment (docker/spark-optimizer.yaml on the Docker stack, the
 * OLake-Helm chart's on the Helm stack) that registers into Fusion's external group on its own.
 * Kubernetes recreates an optimizer that is killed, or killed for memory, and Fusion keeps one
 * optimizer per resource id however many pods register with it.
 *
 * <p>The tests act on the one optimizer every other test compacts with, so the class runs alone:
 * {@link Isolated} keeps every other class of the serial lane from running alongside it.
 */
@ExtendWith(Report.class)
@Tag("serial")
@Isolated
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OptimizerRecoveryIT extends ItBase {
  /** How long Kubernetes and Fusion get to bring back a registered optimizer. */
  private static final Duration RECREATE_TIMEOUT = Duration.ofSeconds(180);

  /** Kubernetes' reason for a container the kernel killed for going over its memory limit. */
  private static final String OOM_KILLED = "OOMKilled";

  /**
   * The optimizer pod is killed while a FULL runs. Kubernetes starts a new pod, which registers as
   * a new optimizer under the same job id; the task the killed one held is handed to it, the
   * process ends instead of staying RUNNING, and the table holds either the old snapshot or the
   * process's commit, never part of one.
   */
  @Test
  @Order(1)
  void killedOptimizerIsRecreatedAndTakesOverTheTask() {
    TestTable t = TestTable.create("optimizer_kill");
    t.cdc();
    t.load();
    t.load();
    requireDeleteFiles(t);
    String before = t.currentSnapshotId();
    JsonNode killed = onlyLiveOptimizer();
    String killedToken = Json.text(killed, Fields.TOKEN);

    // Timing trick, not part of the scenario: the kill must land while the FULL's task runs. A warm
    // executor rewrites a table this small in well under a second (about 90 ms on the Docker
    // stack), faster than the 3 s poll can see the process RUNNING, so the FULL would end before
    // the kill. Without executors the optimizer holds the task until Kubernetes starts a new
    // executor, which takes several seconds: the window in which the kill lands.
    Kube.deletePodsNow(Kube.EXECUTOR_PODS);

    Set<String> known = fusion.processIds(t.namespace(), t.name());
    setCrons(t, FULL);
    Fusion.Process run;
    JsonNode recreated;
    try {
      Fusion.Process running =
          fusion.awaitProcess(
              t.namespace(),
              t.name(),
              known,
              PROCESS_TIMEOUT,
              p -> RUNNING.equals(p.status()) || p.terminal());
      if (running.terminal()) {
        fail("setup error: the FULL ended before the optimizer could be killed: " + running);
      }
      Kube.deletePodsNow(Kube.OPTIMIZER_PODS);
      recreated =
          Await.until(
                  "one live optimizer other than " + killedToken,
                  RECREATE_TIMEOUT,
                  fusion::liveOptimizers,
                  live ->
                      live.size() == 1 && !killedToken.equals(Json.text(live.get(0), Fields.TOKEN)))
              .get(0);
      run =
          fusion.awaitProcess(
              t.namespace(),
              t.name(),
              known,
              PROCESS_TIMEOUT,
              p -> p.id().equals(running.id()) && p.terminal());
    } finally {
      setCrons(t);
    }
    Report.process(run);
    String token = Json.text(recreated, Fields.TOKEN);

    // The new optimizer is alive (liveOptimizers saw a fresh heartbeat), alone, and a new process.
    assertEquals(
        Kube.OPTIMIZER_JOB_ID, Json.text(recreated, Fields.JOB_ID), "job id of " + recreated);
    assertEquals(1, fusion.optimizers().size(), "optimizers: " + fusion.optimizers());
    assertNotEquals(killedToken, token, "token of the recreated optimizer");
    assertTrue(
        Json.number(recreated, Fields.START_TIME) > Json.number(killed, Fields.START_TIME),
        "recreated optimizer " + recreated + " started after the killed one " + killed);

    // The killed optimizer's task went to the new one, and the process ended.
    List<JsonNode> tasks = fusion.processTasks(t.namespace(), t.name(), run.id());
    assertTrue(
        tasks.stream().anyMatch(task -> token.equals(task.path(Fields.OPTIMIZER_TOKEN).asText())),
        "a task of " + run + " ran on the recreated optimizer " + token + ": " + tasks);
    assertTrue(
        SUCCESS.equals(run.status()) || FAILED.equals(run.status()),
        "process ends SUCCESS or FAILED: " + run);

    assertNoPartialCommit(t, run, before);
  }

  /**
   * A FULL runs, and the optimizer is then given far less memory than it needs to start, as an
   * operator sets in the Deployment's resources. The kernel kills it for memory (OOMKilled) as it
   * starts, again on every restart, and no optimizer is left. Once its memory is given back, one
   * optimizer is registered again, the process ends instead of staying RUNNING, and the table holds
   * either the old snapshot or the process's commit, never part of one.
   */
  @Test
  @Order(2)
  void oomKilledOptimizerComesBackAndTheProcessEnds() {
    TestTable t = TestTable.create("optimizer_oom");
    t.cdc();
    t.load();
    t.load();
    requireDeleteFiles(t);
    String before = t.currentSnapshotId();
    onlyLiveOptimizer();

    // Timing trick, not part of the scenario: the memory must be cut while the FULL's task runs, so
    // the optimizer goes down with work in flight that the recovered one has to finish. A warm
    // executor rewrites a table this small in well under a second (about 90 ms on the Docker
    // stack), faster than the 3 s poll can see the process RUNNING, so the FULL would end before
    // the memory is cut. Without executors the optimizer holds the task until Kubernetes starts a
    // new executor, which takes several seconds: the window in which the memory is cut.
    Kube.deletePodsNow(Kube.EXECUTOR_PODS);

    Set<String> known = fusion.processIds(t.namespace(), t.name());
    setCrons(t, FULL);
    Fusion.Process run;
    long restoredAt;
    boolean restored = false;
    try {
      Fusion.Process running =
          fusion.awaitProcess(
              t.namespace(),
              t.name(),
              known,
              PROCESS_TIMEOUT,
              p -> RUNNING.equals(p.status()) || p.terminal());

      Kube.setMemory(Kube.OPTIMIZER_DEPLOYMENT, Env.OOM_MEMORY_LIMIT);
      Await.until(
          "the optimizer is killed for memory (OOMKilled) with a limit of "
              + Env.OOM_MEMORY_LIMIT
              + " (lower TEST_OOM_MEMORY_LIMIT if it starts)",
          RECREATE_TIMEOUT,
          () -> Kube.lastTerminationReasons(Kube.OPTIMIZER_PODS),
          reasons -> reasons.contains(OOM_KILLED));
      Await.until(
          "no live optimizer is left in " + Names.OPTIMIZER_GROUP,
          RECREATE_TIMEOUT,
          fusion::liveOptimizers,
          List::isEmpty);

      restoredAt = System.currentTimeMillis();
      Kube.rolloutUndo(Kube.OPTIMIZER_DEPLOYMENT);
      restored = true;
      Kube.rolloutStatus(Kube.OPTIMIZER_DEPLOYMENT);
      run =
          fusion.awaitProcess(
              t.namespace(),
              t.name(),
              known,
              PROCESS_TIMEOUT,
              p -> p.id().equals(running.id()) && p.terminal());
    } finally {
      setCrons(t);
      if (!restored) {
        Kube.rolloutUndo(Kube.OPTIMIZER_DEPLOYMENT);
        Kube.rolloutStatus(Kube.OPTIMIZER_DEPLOYMENT);
      }
    }
    Report.process(run);

    // One optimizer is back, the one started with its memory given back.
    JsonNode recreated = onlyLiveOptimizer();
    String token = Json.text(recreated, Fields.TOKEN);
    assertEquals(
        Kube.OPTIMIZER_JOB_ID, Json.text(recreated, Fields.JOB_ID), "job id of " + recreated);
    assertEquals(1, fusion.optimizers().size(), "optimizers: " + fusion.optimizers());
    assertTrue(
        Json.number(recreated, Fields.START_TIME) > restoredAt,
        "optimizer " + recreated + " started after its memory was given back");
    assertTrue(
        SUCCESS.equals(run.status()) || FAILED.equals(run.status()),
        "process ends SUCCESS or FAILED: " + run);
    if (SUCCESS.equals(run.status())) {
      List<JsonNode> tasks = fusion.processTasks(t.namespace(), t.name(), run.id());
      assertTrue(
          tasks.stream().anyMatch(task -> token.equals(task.path(Fields.OPTIMIZER_TOKEN).asText())),
          "a task of " + run + " ran on the recreated optimizer " + token + ": " + tasks);
    }
    assertNoPartialCommit(t, run, before);
  }

  /** Two pods of the Deployment register with the same job id: Fusion keeps one optimizer. */
  @Test
  @Order(3)
  void twoReplicasLeaveOneOptimizer() {
    String first = Json.text(onlyLiveOptimizer(), Fields.TOKEN);
    try {
      Kube.scale(Kube.OPTIMIZER_DEPLOYMENT, 2);
      Kube.rolloutStatus(Kube.OPTIMIZER_DEPLOYMENT);
      Await.until(
          "the second replica registers as an optimizer other than " + first,
          RECREATE_TIMEOUT,
          fusion::liveOptimizers,
          live -> live.stream().anyMatch(o -> !first.equals(Json.text(o, Fields.TOKEN))));

      List<JsonNode> optimizers = fusion.optimizers();
      assertEquals(1, optimizers.size(), "optimizers: " + optimizers);
    } finally {
      Kube.scale(Kube.OPTIMIZER_DEPLOYMENT, 1);
      Kube.rolloutStatus(Kube.OPTIMIZER_DEPLOYMENT);
      onlyLiveOptimizer();
    }
  }

  /**
   * No half-finished commit: the table is at the process's commit, or still at {@code before}, and
   * its rows match the source.
   */
  private static void assertNoPartialCommit(TestTable t, Fusion.Process run, String before) {
    if (SUCCESS.equals(run.status())) {
      Await.until(
          "Spark sees Fusion's newest snapshot of " + t.ident(),
          Duration.ofMinutes(2),
          () ->
              List.of(
                  String.valueOf(t.currentSnapshotId()),
                  String.valueOf(fusion.latestSnapshotId(t.namespace(), t.name()))),
          ids -> ids.get(0).equals(ids.get(1)));
      assertNotEquals(before, t.currentSnapshotId(), "the FULL committed a snapshot");
    } else {
      assertEquals(before, t.currentSnapshotId(), "a FAILED process commits nothing");
    }
    assertRows(t);
  }

  /** Waits until the group has exactly one live optimizer and returns it. */
  private static JsonNode onlyLiveOptimizer() {
    return Await.until(
            "exactly one live optimizer in " + Names.OPTIMIZER_GROUP,
            RECREATE_TIMEOUT,
            fusion::liveOptimizers,
            live -> live.size() == 1)
        .get(0);
  }
}

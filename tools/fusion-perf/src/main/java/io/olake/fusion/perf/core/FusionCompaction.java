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

import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * One Fusion compaction on demand. Fusion compacts only when a cron fires, so this sets the type's
 * cron to fire every minute, waits for the run it starts, and clears the cron again.
 */
public final class FusionCompaction {
  private static final Logger LOG = LoggerFactory.getLogger(FusionCompaction.class);

  /** Fires at the start of every minute; Fusion's cron tick sees it within about a minute. */
  static final String EVERY_MINUTE = "* * * * *";

  private static final Duration POLL_INTERVAL = Duration.ofSeconds(5);

  private final FusionApi fusion;
  private final String catalog;
  private final long targetSizeBytes;
  private final Duration runTimeout;
  private final ExecutorPods executorPods;
  private final DriverPod driverPod;
  private final MemorySampler memorySampler;

  /**
   * @param catalog the table's catalog name in Fusion
   * @param targetSizeBytes {@code self-optimizing.target-size} for the run
   * @param runTimeout how long to wait for Fusion to start and finish the run
   * @param executorPods reads the optimizer's executor pods after a measured run, or null to not
   *     measure resources
   * @param driverPod reads the optimizer's driver before and after the run, or null to not measure
   *     it; used only with {@code executorPods}
   * @param memorySampler samples the optimizer's memory during the run, or null to not sample it;
   *     used only with {@code executorPods}
   */
  public FusionCompaction(
      FusionApi fusion,
      String catalog,
      long targetSizeBytes,
      Duration runTimeout,
      ExecutorPods executorPods,
      DriverPod driverPod,
      MemorySampler memorySampler) {
    this.fusion = fusion;
    this.catalog = catalog;
    this.targetSizeBytes = targetSizeBytes;
    this.runTimeout = runTimeout;
    this.executorPods = executorPods;
    this.driverPod = executorPods == null ? null : driverPod;
    this.memorySampler = executorPods == null ? null : memorySampler;
  }

  /**
   * Runs exactly one compaction of {@code type} on the table's current snapshot and waits for it.
   * Never throws for a run that fails or misbehaves; the result carries the reason instead.
   */
  public CompactionResult compactOnce(Table table, CompactionType type) {
    table.refresh();
    if (table.currentSnapshot() == null) {
      return CompactionResult.failed(type, null, "table has no snapshot");
    }
    long baseId = table.currentSnapshot().snapshotId();
    TableIdentifier id = fusionIdentifier(table);
    Instant deadline = Instant.now().plus(runTimeout);
    Optional<List<FusionProcess>> before = waitForTable(id, deadline);
    if (before.isEmpty()) {
      return CompactionResult.failed(type, null, "Fusion does not know the table");
    }
    Set<String> seen =
        before.get().stream().map(FusionProcess::processId).collect(Collectors.toSet());
    Predicate<FusionProcess> isNew = process -> !seen.contains(process.processId());

    // The driver is read before each poll until the run shows up; the last reading before the
    // run's start time is the run's starting point. The run's start is known only afterwards.
    List<DriverPod.Reading> driverBefore = new ArrayList<>();
    boolean[] runSeen = {false};
    Runnable readDriver =
        () -> {
          if (driverPod != null && !runSeen[0]) {
            DriverPod.Reading reading = readDriver(table);
            if (reading != null) {
              driverBefore.add(reading);
            }
          }
        };
    readDriver.run();
    List<MemorySampler.Sample> samples = List.of();
    FusionTableConfig.scheduleOnly(table, type, EVERY_MINUTE, targetSizeBytes);
    LOG.info("{}: {} cron set; waiting for Fusion to run it", table.name(), type);
    List<FusionProcess> started;
    try {
      // No run starts before the cron is set; the samples outside the run are dropped later.
      if (memorySampler != null) {
        memorySampler.start();
      }
      started =
          waitFor(
              id,
              deadline,
              isNew,
              processes -> {
                runSeen[0] = true;
                return processes.stream().anyMatch(FusionProcess::isFinal);
              },
              readDriver);
    } finally {
      FusionTableConfig.clearCrons(table);
      if (memorySampler != null) {
        samples = memorySampler.stop();
      }
    }
    if (started == null) {
      return CompactionResult.failed(type, null, "no run finished within " + describe(runTimeout));
    }
    DriverPod.Reading driverAfter = driverPod == null ? null : readDriver(table);
    // A tick between the run's end and the cleared cron may have started another run; wait for it.
    List<FusionProcess> all =
        waitFor(
            id,
            Instant.now().plus(runTimeout),
            isNew,
            processes -> processes.stream().allMatch(FusionProcess::isFinal),
            () -> {});
    if (all == null) {
      return CompactionResult.failed(
          type, null, "a second run did not finish within " + describe(runTimeout));
    }
    CompactionResult result = check(table, type, baseId, all);
    if (executorPods == null || result.errorReason().isPresent()) {
      return result;
    }
    return result.withResources(
        resources(table, type, all.get(0), driverBefore, driverAfter, samples));
  }

  /** Checks the run against what one Fusion compaction of {@code type} commits. */
  private CompactionResult check(
      Table table, CompactionType type, long baseId, List<FusionProcess> runs) {
    FusionProcess first = runs.get(0);
    if (!type.name().equals(first.type()) || "SKIPPED".equals(first.status())) {
      String got = "SKIPPED".equals(first.status()) ? "SKIPPED" : first.type();
      return CompactionResult.failed(type, first.processId(), "expected " + type + ", got " + got);
    }
    if (!first.isSuccess()) {
      String reason = first.failReason() == null ? "" : ": " + first.failReason();
      return CompactionResult.failed(type, first.processId(), "run " + first.status() + reason);
    }
    long successes = runs.stream().filter(FusionProcess::isSuccess).count();
    if (successes > 1) {
      return CompactionResult.failed(
          type, first.processId(), successes + " runs committed on the same snapshot");
    }
    List<Snapshot> committed = Snapshots.after(table, baseId);
    if (committed.isEmpty()) {
      return CompactionResult.failed(type, first.processId(), "run committed nothing");
    }
    if (!isOneFusionCommit(committed)) {
      return CompactionResult.failed(
          type, first.processId(), "unexpected snapshots after the base: " + describe(committed));
    }
    LOG.info("{}: {} run {} took {} ms", table.name(), type, first.processId(), first.durationMs());
    return CompactionResult.measured(type, first.processId(), first.durationMs());
  }

  /**
   * The resources of the run, or null when the executor pods cannot be read; without a driver
   * reading before the run's start and one after it, the driver's CPU is left out, and without a
   * memory sample during the run, the memory. A run is never failed for its resources.
   */
  private ResourceUsage resources(
      Table table,
      CompactionType type,
      FusionProcess run,
      List<DriverPod.Reading> driverBefore,
      DriverPod.Reading driverAfter,
      List<MemorySampler.Sample> samples) {
    Instant start = Instant.ofEpochMilli(run.startTime());
    Instant finish = Instant.ofEpochMilli(run.finishTime());
    try {
      ResourceUsage usage = ResourceUsage.of(executorPods.list(), start, finish);
      if (memorySampler != null) {
        ResourceUsage.Memory memory = ResourceUsage.Memory.of(samples, start, finish);
        if (memory == null) {
          LOG.warn(
              "{}: {} run {}: memory not measured: no sample during the run",
              table.name(),
              type,
              run.processId());
        }
        usage = usage.withMemory(memory);
      }
      DriverPod.Reading before = null;
      for (DriverPod.Reading reading : driverBefore) {
        if (!reading.at().isAfter(start)) {
          before = reading;
        }
      }
      if (driverPod != null) {
        if (before == null || driverAfter == null) {
          LOG.warn(
              "{}: {} run {}: driver not measured: no reading {}",
              table.name(),
              type,
              run.processId(),
              before == null ? "before the run's start" : "after the run");
        } else {
          try {
            usage = usage.withDriver(before, driverAfter);
          } catch (PerfException e) {
            LOG.warn(
                "{}: {} run {}: driver not measured: {}",
                table.name(),
                type,
                run.processId(),
                e.getMessage());
          }
        }
      }
      LOG.info("{}: {} run {}: {}", table.name(), type, run.processId(), usage.describe());
      return usage;
    } catch (PerfException e) {
      LOG.warn(
          "{}: {} run {}: resources not measured: {}",
          table.name(),
          type,
          run.processId(),
          e.getMessage());
      return null;
    }
  }

  /** The driver's counters now, or null (logged) when they cannot be read. */
  private DriverPod.Reading readDriver(Table table) {
    try {
      return driverPod.read();
    } catch (PerfException e) {
      LOG.warn("{}: driver not read: {}", table.name(), e.getMessage());
      return null;
    }
  }

  /**
   * One Fusion commit is a rewrite, followed by a delete-only row delta when the run adds delete
   * files without removing any (IcebergTableCommit in fusion-ams); both carry Fusion's producer.
   */
  static boolean isOneFusionCommit(List<Snapshot> committed) {
    boolean byFusion =
        committed.stream()
            .allMatch(
                snapshot ->
                    SnapshotKeys.FUSION_PRODUCER.equals(
                        snapshot.summary().get(SnapshotKeys.PRODUCER)));
    if (!byFusion) {
      return false;
    }
    if (committed.size() == 1) {
      return DataOperations.REPLACE.equals(committed.get(0).operation());
    }
    return committed.size() == 2
        && DataOperations.REPLACE.equals(committed.get(0).operation())
        && DataOperations.DELETE.equals(committed.get(1).operation());
  }

  /**
   * Waits, up to the run timeout, until none of the table's Fusion runs is still running. A run
   * that outlives its type's timeout keeps running in Fusion: the next type's cron would be skipped
   * while it runs, and its commit would land after the table was rolled back. Call it only once
   * Fusion lists the table, that is after a type has run on it.
   *
   * @throws PerfException when a run is still running, or Fusion cannot be read, at the deadline
   */
  public void awaitIdle(Table table) {
    TableIdentifier id = fusionIdentifier(table);
    Instant deadline = Instant.now().plus(runTimeout);
    boolean logged = false;
    while (true) {
      String problem;
      try {
        List<String> running =
            fusion.optimizingProcesses(catalog, id).stream()
                .filter(process -> !process.isFinal())
                .map(process -> process.type() + " " + process.processId())
                .collect(Collectors.toList());
        if (running.isEmpty()) {
          return;
        }
        problem = "Fusion run " + String.join(", ", running) + " still running";
        if (!logged) {
          LOG.info("{}: {}; waiting for it to end", table.name(), problem);
          logged = true;
        }
      } catch (PerfException e) {
        problem = "Fusion not readable: " + e.getMessage();
      }
      if (!Instant.now().isBefore(deadline)) {
        throw new PerfException(problem + " after " + describe(runTimeout));
      }
      sleep();
    }
  }

  /**
   * The table's processes once Fusion lists them, or empty at the deadline. Fusion discovers a new
   * table only at its next table sync, and answers with an error until then.
   */
  private Optional<List<FusionProcess>> waitForTable(TableIdentifier id, Instant deadline) {
    PerfException last = null;
    while (Instant.now().isBefore(deadline)) {
      try {
        return Optional.of(fusion.optimizingProcesses(catalog, id));
      } catch (PerfException e) {
        last = e;
        sleep();
      }
    }
    if (last != null) {
      LOG.warn("{}: Fusion did not list the table: {}", id, last.getMessage());
    }
    return Optional.empty();
  }

  /**
   * Polls the table's new processes, oldest first, until {@code done} holds for them. A failed call
   * (Fusion restarting, for example) is retried until the deadline.
   *
   * @param beforePoll runs before each poll
   * @return the new processes, or null at the deadline
   */
  private List<FusionProcess> waitFor(
      TableIdentifier id,
      Instant deadline,
      Predicate<FusionProcess> isNew,
      Predicate<List<FusionProcess>> done,
      Runnable beforePoll) {
    while (Instant.now().isBefore(deadline)) {
      beforePoll.run();
      List<FusionProcess> processes;
      try {
        processes = fusion.optimizingProcesses(catalog, id);
      } catch (PerfException e) {
        LOG.warn("{}: polling Fusion failed, retrying: {}", id, e.getMessage());
        sleep();
        continue;
      }
      List<FusionProcess> fresh =
          processes.stream()
              .filter(isNew)
              .sorted(Comparator.comparing(process -> Long.parseLong(process.processId())))
              .collect(Collectors.toList());
      if (!fresh.isEmpty() && done.test(fresh)) {
        return fresh;
      }
      sleep();
    }
    return null;
  }

  /** The table's identifier inside its catalog; catalogs name tables "<catalog>.<identifier>". */
  private static TableIdentifier fusionIdentifier(Table table) {
    String name = table.name();
    return TableIdentifier.parse(name.substring(name.indexOf('.') + 1));
  }

  private static String describe(List<Snapshot> snapshots) {
    return snapshots.stream()
        .map(
            snapshot ->
                snapshot.operation() + " by " + snapshot.summary().get(SnapshotKeys.PRODUCER))
        .collect(Collectors.joining(", "));
  }

  private static String describe(Duration duration) {
    return duration.toSeconds() % 60 == 0 ? duration.toMinutes() + "m" : duration.toSeconds() + "s";
  }

  private static void sleep() {
    try {
      Thread.sleep(POLL_INTERVAL.toMillis());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PerfException("Interrupted while waiting for Fusion", e);
    }
  }
}

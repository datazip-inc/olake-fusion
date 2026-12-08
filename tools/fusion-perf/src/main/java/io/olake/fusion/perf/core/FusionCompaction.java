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

  /**
   * @param catalog the table's catalog name in Fusion
   * @param targetSizeBytes {@code self-optimizing.target-size} for the run
   * @param runTimeout how long to wait for Fusion to start and finish the run
   */
  public FusionCompaction(
      FusionApi fusion, String catalog, long targetSizeBytes, Duration runTimeout) {
    this.fusion = fusion;
    this.catalog = catalog;
    this.targetSizeBytes = targetSizeBytes;
    this.runTimeout = runTimeout;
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

    FusionTableConfig.scheduleOnly(table, type, EVERY_MINUTE, targetSizeBytes);
    LOG.info("{}: {} cron set; waiting for Fusion to run it", table.name(), type);
    List<FusionProcess> started;
    try {
      started =
          waitFor(
              id,
              deadline,
              isNew,
              processes -> processes.stream().anyMatch(FusionProcess::isFinal));
    } finally {
      FusionTableConfig.clearCrons(table);
    }
    if (started == null) {
      return CompactionResult.failed(type, null, "no run finished within " + describe(runTimeout));
    }
    // A tick between the run's end and the cleared cron may have started another run; wait for it.
    List<FusionProcess> all =
        waitFor(
            id,
            Instant.now().plus(runTimeout),
            isNew,
            processes -> processes.stream().allMatch(FusionProcess::isFinal));
    if (all == null) {
      return CompactionResult.failed(
          type, null, "a second run did not finish within " + describe(runTimeout));
    }
    return check(table, type, baseId, all);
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
   * @return the new processes, or null at the deadline
   */
  private List<FusionProcess> waitFor(
      TableIdentifier id,
      Instant deadline,
      Predicate<FusionProcess> isNew,
      Predicate<List<FusionProcess>> done) {
    while (Instant.now().isBefore(deadline)) {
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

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

import io.olake.fusion.FusionTable;
import io.olake.fusion.TableRuntime;
import io.olake.fusion.config.OptimizingConfig;
import io.olake.fusion.config.TableConfiguration;
import io.olake.fusion.iceberg.Constants;
import io.olake.fusion.metrics.MetricRegistry;
import io.olake.fusion.optimizing.OptimizingType;
import io.olake.fusion.optimizing.TableRuntimeOptimizingState;
import io.olake.fusion.optimizing.plan.AbstractOptimizingEvaluator;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.FusionServiceConstants;
import io.olake.fusion.server.optimizing.LogWriter;
import io.olake.fusion.server.optimizing.OptimizingProcess;
import io.olake.fusion.server.optimizing.OptimizingStatus;
import io.olake.fusion.server.optimizing.S3LogStore.LogType;
import io.olake.fusion.server.optimizing.TaskRuntime;
import io.olake.fusion.server.persistence.mapper.OptimizerMapper;
import io.olake.fusion.server.persistence.mapper.OptimizingProcessMapper;
import io.olake.fusion.server.persistence.mapper.SnapshotExpiryProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.server.resource.OptimizerInstance;
import io.olake.fusion.server.table.cleanup.CleanupOperation;
import io.olake.fusion.server.table.cleanup.TableRuntimeCleanupState;
import io.olake.fusion.server.utils.IcebergTableUtil;
import io.olake.fusion.server.utils.SnowflakeIdGenerator;
import io.olake.fusion.table.StateKey;
import io.olake.fusion.table.TableHealth;
import io.olake.fusion.table.TableProperties;
import io.olake.fusion.table.TableRuntimeStore;
import io.olake.fusion.utils.ExceptionUtil;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

/** Default table runtime implementation. */
public class DefaultTableRuntime extends AbstractTableRuntime implements TableRuntime {

  private static final Logger LOG = LoggerFactory.getLogger(DefaultTableRuntime.class);

  public static final SnowflakeIdGenerator ID_GENERATOR = new SnowflakeIdGenerator();

  private static final StateKey<TableRuntimeOptimizingState> OPTIMIZING_STATE_KEY =
      StateKey.stateKey("optimizing_state")
          .jsonType(TableRuntimeOptimizingState.class)
          .defaultValue(new TableRuntimeOptimizingState());

  private static final StateKey<AbstractOptimizingEvaluator.PendingInput> PENDING_INPUT_KEY =
      StateKey.stateKey("pending_input")
          .jsonType(AbstractOptimizingEvaluator.PendingInput.class)
          .defaultValue(new AbstractOptimizingEvaluator.PendingInput());

  private static final StateKey<TableRuntimeCleanupState> CLEANUP_STATE_KEY =
      StateKey.stateKey("cleanup_state")
          .jsonType(TableRuntimeCleanupState.class)
          .defaultValue(new TableRuntimeCleanupState());

  private static final StateKey<Long> PROCESS_ID_KEY =
      StateKey.stateKey("process_id").longType().defaultValue(0L);

  public static final List<StateKey<?>> REQUIRED_STATES =
      Lists.newArrayList(
          OPTIMIZING_STATE_KEY, PENDING_INPUT_KEY, PROCESS_ID_KEY, CLEANUP_STATE_KEY);

  private final TableOptimizingMetrics optimizingMetrics;
  private final TableOrphanFilesCleaningMetrics orphanFilesCleaningMetrics;
  private final TableSummaryMetrics tableSummaryMetrics;
  private volatile long lastPlanTime;
  private volatile OptimizingProcess optimizingProcess;
  private volatile OptimizingType pendingCronType;
  private final List<TaskRuntime.TaskQuota> taskQuotas = new CopyOnWriteArrayList<>();

  public DefaultTableRuntime(TableRuntimeStore store) {
    super(store);
    this.optimizingMetrics =
        new TableOptimizingMetrics(store.getTableIdentifier(), store.getGroupName());
    this.orphanFilesCleaningMetrics =
        new TableOrphanFilesCleaningMetrics(store.getTableIdentifier());
    this.tableSummaryMetrics = new TableSummaryMetrics(store.getTableIdentifier());
    this.tableSummaryMetrics.refreshHealth(getTableHealth());
  }

  public void recover(OptimizingProcess optimizingProcess) {
    if (!getOptimizingStatus().isProcessing()
        || !Objects.equals(optimizingProcess.getProcessId(), getProcessId())) {
      throw new IllegalStateException("Table runtime and processing are not matched!");
    }
    this.optimizingProcess = optimizingProcess;
    if (this.optimizingProcess.getStatus() == ProcessStatus.SUCCESS) {
      completeProcess(true);
    }
  }

  @Override
  public void registerMetric(MetricRegistry metricRegistry) {
    // TODO: extract method to interface.
    this.optimizingMetrics.register(metricRegistry);
    this.orphanFilesCleaningMetrics.register(metricRegistry);
    this.tableSummaryMetrics.register(metricRegistry);
  }

  public TableOrphanFilesCleaningMetrics getOrphanFilesCleaningMetrics() {
    return orphanFilesCleaningMetrics;
  }

  public long getCurrentSnapshotId() {
    return store().getState(OPTIMIZING_STATE_KEY).getCurrentSnapshotId();
  }

  public long getLastPlanTime() {
    return lastPlanTime;
  }

  public void setLastPlanTime(long lastPlanTime) {
    this.lastPlanTime = lastPlanTime;
  }

  public OptimizingStatus getOptimizingStatus() {
    return OptimizingStatus.ofCode(getStatusCode());
  }

  public long getLastMajorOptimizingTime() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastMajorOptimizingTime();
  }

  public long getLastFullOptimizingTime() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastFullOptimizingTime();
  }

  public long getLastMinorOptimizingTime() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastMinorOptimizingTime();
  }

  /**
   * Returns the type of the last successfully completed optimization, or {@code null} if none has
   * ever run. Used by the cron-tick scheduler to determine which types are still "necessary".
   */
  public OptimizingType getLastOptimizingType() {
    String raw = store().getState(OPTIMIZING_STATE_KEY).getLastOptimizingType();
    if (raw == null || raw.isEmpty()) {
      return null;
    }
    try {
      return OptimizingType.valueOf(raw);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  public long getLastOptimizedSnapshotId() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastOptimizedSnapshotId();
  }

  public OptimizingConfig getOptimizingConfig() {
    return getTableConfiguration().getOptimizingConfig();
  }

  public AbstractOptimizingEvaluator.PendingInput getPendingInput() {
    return store().getState(PENDING_INPUT_KEY);
  }

  public long getProcessId() {
    return store().getState(PROCESS_ID_KEY);
  }

  public OptimizingProcess getOptimizingProcess() {
    return optimizingProcess;
  }

  public void addTaskQuota(TaskRuntime.TaskQuota taskQuota) {
    doAsIgnoreError(OptimizingProcessMapper.class, mapper -> mapper.insertTaskQuota(taskQuota));
    taskQuotas.add(taskQuota);
    long validTime = System.currentTimeMillis() - FusionServiceConstants.QUOTA_LOOK_BACK_TIME;
    this.taskQuotas.removeIf(task -> task.checkExpired(validTime));
  }

  /**
   * TODO: this is not final solution
   *
   * @param startTimeMills
   */
  public void resetTaskQuotas(long startTimeMills) {
    store()
        .synchronizedInvoke(
            () -> {
              long minProcessId = SnowflakeIdGenerator.getMinSnowflakeId(startTimeMills);
              taskQuotas.clear();
              taskQuotas.addAll(
                  getAs(
                      OptimizingProcessMapper.class,
                      mapper ->
                          mapper.selectTaskQuotasByTime(
                              getTableIdentifier().getId(), minProcessId)));
            });
  }

  public double calculateQuotaOccupy() {
    double targetQuota = getOptimizingConfig().getTargetQuota();
    int targetQuotaLimit =
        targetQuota > 1 ? (int) targetQuota : (int) Math.ceil(targetQuota * getThreadCount());
    return (double) getQuotaTime() / FusionServiceConstants.QUOTA_LOOK_BACK_TIME / targetQuotaLimit;
  }

  public boolean isAllowPartialCommit() {
    return getOptimizingConfig().isAllowPartialCommit();
  }

  public void setPendingInput(AbstractOptimizingEvaluator.PendingInput pendingInput) {
    long pendingFileSize =
        pendingInput.getDataFileSize()
            + pendingInput.getEqualityDeleteBytes()
            + pendingInput.getPositionalDeleteBytes();
    int pendingFileCount =
        pendingInput.getDataFileCount()
            + pendingInput.getEqualityDeleteFileCount()
            + pendingInput.getPositionalDeleteFileCount();
    store()
        .begin()
        .updateState(PENDING_INPUT_KEY, i -> pendingInput)
        .updateStatusCode(
            code -> {
              if (code == OptimizingStatus.IDLE.getCode()) {
                LOG.info(
                    "{} status changed from idle to pending with pendingInput {}",
                    getTableIdentifier(),
                    pendingInput);
                return OptimizingStatus.PENDING.getCode();
              }
              return code;
            })
        .updateTableSummary(
            summary -> {
              summary.setTotalFileSize(pendingFileSize);
              summary.setTotalFileCount(pendingFileCount);
            })
        .commit();
  }

  /** Stores the table summary: file totals and the table summary metrics. */
  public void setTableSummary(AbstractOptimizingEvaluator.PendingInput tableSummary) {
    store()
        .begin()
        .updateTableSummary(
            summary -> {
              summary.setTotalFileCount(tableSummary.getTotalFileCount());
              summary.setTotalFileSize(tableSummary.getTotalFileSize());
            })
        .commit();
    tableSummaryMetrics.refresh(tableSummary);
  }

  /** Returns the latest health result, null when the table has not been checked yet. */
  public TableHealth getTableHealth() {
    return store().getTableSummary().getHealth();
  }

  /**
   * Size of the table's live data files: from the last health check, or from the table summary
   * until the table is checked.
   */
  public long getDataSize() {
    TableHealth health = getTableHealth();
    return health != null
        ? health.getCounts().getDataSize()
        : store().getTableSummary().getTotalFileSize();
  }

  /** Stores a new health result; the health score metric follows it. */
  public void setTableHealth(TableHealth health) {
    store().begin().updateTableSummary(summary -> summary.setHealth(health)).commit();
    tableSummaryMetrics.refreshHealth(health);
  }

  /** Whether OLake wrote the table: it has the {@code olake_2pc} property. */
  public boolean isOlakeCreated() {
    return store().getTableConfig().containsKey(TableProperties.OLAKE_2PC);
  }

  public DefaultTableRuntime refresh(FusionTable table) {
    Map<String, String> tableConfig = table.properties();
    TableConfiguration newConfiguration = TableConfigurations.parseTableConfig(tableConfig);
    String newGroupName = newConfiguration.getOptimizingConfig().getOptimizerGroup();

    if (!Objects.equals(getGroupName(), newGroupName)) {
      if (optimizingProcess != null) {
        optimizingProcess.close(false);
      }
      this.optimizingMetrics.optimizerGroupChanged(getGroupName());
    }

    store()
        .begin()
        .updateTableConfig(
            config -> {
              config.clear();
              config.putAll(tableConfig);
            })
        .updateGroup(g -> newGroupName)
        .updateState(
            OPTIMIZING_STATE_KEY,
            s -> {
              refreshSnapshots(table, s);
              return s;
            })
        .commit();
    return this;
  }

  private static boolean isOptimizingType(String name) {
    for (OptimizingType type : OptimizingType.values()) {
      if (type.name().equals(name)) {
        return true;
      }
    }
    return false;
  }

  private String triggeredTypeName(long processId) {
    TableProcessMeta processMeta =
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId));
    return processMeta.getProcessType();
  }

  public void beginPlanning() {
    long processId = getProcessId();
    String optimizingTypeName = triggeredTypeName(processId);
    Map<String, String> summary = new HashMap<>();
    summary.put("optimizingType", optimizingTypeName);
    doAs(
        TableProcessMapper.class,
        mapper ->
            mapper.updateProcess(
                getTableIdentifier().getId(),
                processId,
                "",
                ProcessStatus.PLANNING,
                OptimizingStatus.PLANNING.name().toLowerCase(),
                0,
                0L,
                "",
                new HashMap<>(),
                summary));

    store()
        .begin()
        .updateStatusCode(code -> OptimizingStatus.PLANNING.getCode())
        .updateState(PROCESS_ID_KEY, any -> processId)
        .commit();
  }

  public void planFailed(String reason, Throwable throwable) {
    long processId = getProcessId();
    boolean failed = finalizePlanningProcess(ProcessStatus.FAILED, reason);

    store()
        .begin()
        .updateStatusCode(code -> OptimizingStatus.IDLE.getCode())
        .updateState(PROCESS_ID_KEY, any -> 0L)
        .commit();
    this.pendingCronType = null;
    // Best effort, and written once the table is IDLE again.
    if (failed) {
      appendDriverLogEntry(processId, "ERROR", describeThrowable(throwable, reason), throwable);
      LogWriter.get().upload(LogType.OPTIMIZATION, processId);
    }
  }

  public void beginProcess(OptimizingProcess optimizingProcess) {
    this.optimizingProcess = optimizingProcess;

    store()
        .begin()
        .updateState(PROCESS_ID_KEY, any -> optimizingProcess.getProcessId())
        .updateStatusCode(
            code ->
                OptimizingStatus.ofOptimizingType(optimizingProcess.getOptimizingType()).getCode())
        .updateState(PENDING_INPUT_KEY, any -> new AbstractOptimizingEvaluator.PendingInput())
        .commit();
  }

  public long getLastCleanTime(CleanupOperation operation) {
    TableRuntimeCleanupState state = store().getState(CLEANUP_STATE_KEY);
    switch (operation) {
      case ORPHAN_FILES_CLEANING:
        return state.getLastOrphanFilesCleanTime();
      case DANGLING_DELETE_FILES_CLEANING:
        return state.getLastDanglingDeleteFilesCleanTime();
      case DATA_EXPIRING:
        return state.getLastDataExpiringTime();
      case SNAPSHOTS_EXPIRING:
        return state.getLastSnapshotsExpiringTime();
      default:
        return 0L;
    }
  }

  public void updateLastCleanTime(CleanupOperation operation, long time) {
    store()
        .begin()
        .updateState(
            CLEANUP_STATE_KEY,
            state -> {
              switch (operation) {
                case ORPHAN_FILES_CLEANING:
                  state.setLastOrphanFilesCleanTime(time);
                  break;
                case DANGLING_DELETE_FILES_CLEANING:
                  state.setLastDanglingDeleteFilesCleanTime(time);
                  break;
                case DATA_EXPIRING:
                  state.setLastDataExpiringTime(time);
                  break;
                case SNAPSHOTS_EXPIRING:
                  state.setLastSnapshotsExpiringTime(time);
                  break;
              }
              return state;
            })
        .commit();
  }

  public void completeProcess(boolean success) {
    OptimizingType processType = optimizingProcess.getOptimizingType();

    store()
        .begin()
        .updateState(
            OPTIMIZING_STATE_KEY,
            state -> {
              if (success) {
                // Only advance the snapshot checkpoints on success. Leaving them at their previous
                // values on failure ensures the next cron tick sees a snapshot change and
                // re-schedules the optimization instead of treating the table as already optimized.
                state.setLastOptimizedSnapshotId(optimizingProcess.getTargetSnapshotId());
                state.setLastOptimizingType(processType.name());
              }

              if (processType == OptimizingType.MINOR) {
                state.setLastMinorOptimizingTime(optimizingProcess.getPlanTime());
              } else if (processType == OptimizingType.MAJOR) {
                state.setLastMajorOptimizingTime(optimizingProcess.getPlanTime());
              } else if (processType == OptimizingType.FULL) {
                state.setLastFullOptimizingTime(optimizingProcess.getPlanTime());
              }
              return state;
            })
        .updateStatusCode(code -> OptimizingStatus.IDLE.getCode())
        .commit();

    optimizingMetrics.processComplete(processType, success, optimizingProcess.getPlanTime());
    optimizingProcess = null;
    this.pendingCronType = null;
  }

  public void completeEmptyProcess(long targetSnapshotId) {
    OptimizingStatus originalStatus = getOptimizingStatus();
    boolean needUpdate =
        originalStatus == OptimizingStatus.PLANNING || originalStatus == OptimizingStatus.PENDING;
    if (!needUpdate) {
      return;
    }

    String triggeredType = triggeredTypeName(getProcessId());
    String reason =
        String.format(
            "cron fired for %s but planner evaluated and found no data to process", triggeredType);

    finalizePlanningProcess(ProcessStatus.SKIPPED, reason);

    store()
        .begin()
        .updateStatusCode(code -> OptimizingStatus.IDLE.getCode())
        // The planner found nothing to do in this snapshot, so later cron ticks can skip without
        // planning until the table changes. This also absorbs Fusion's own optimize commit, which
        // completeProcess leaves ahead of lastOptimizedSnapshotId.
        .updateState(
            OPTIMIZING_STATE_KEY,
            state -> {
              state.setLastOptimizedSnapshotId(targetSnapshotId);
              // Only the type that fired is known to have nothing to do in this snapshot; a higher
              // type may still have work (an empty MINOR says nothing about MAJOR's files). Record
              // it, so the cron check still plans the higher types on this snapshot.
              if (isOptimizingType(triggeredType)) {
                state.setLastOptimizingType(triggeredType);
              }
              return state;
            })
        .updateState(PENDING_INPUT_KEY, any -> new AbstractOptimizingEvaluator.PendingInput())
        .updateState(PROCESS_ID_KEY, any -> 0L)
        .commit();
    this.pendingCronType = null;
  }

  // mark the planning process as failed or skipped in the database; false if none was planning
  private boolean finalizePlanningProcess(ProcessStatus status, String reason) {

    long processId = getProcessId();
    if (getOptimizingStatus() != OptimizingStatus.PLANNING || processId == 0) {
      return false;
    }

    long now = System.currentTimeMillis();
    Map<String, String> summary = new HashMap<>();
    summary.put("optimizingType", triggeredTypeName(processId));
    if (status == ProcessStatus.SKIPPED) {
      summary.put("skipReason", reason);
    }

    try {
      doAs(
          TableProcessMapper.class,
          mapper ->
              mapper.updateProcess(
                  getTableIdentifier().getId(),
                  processId,
                  "",
                  status,
                  status.name().toLowerCase(),
                  0,
                  now,
                  reason,
                  new HashMap<>(),
                  summary));
    } catch (Exception e) {
      LOG.warn(
          "Failed to finalize planning process for table {} and process id {}",
          getTableIdentifier(),
          processId,
          e);
    }
    return true;
  }

  // Best effort: never throws, as callers run inside the optimizing state machine.
  public void appendDriverLogEntry(
      long processId, String level, String message, Throwable throwable) {
    LogWriter.get()
        .appendDriverEntry(
            processId,
            level,
            message,
            throwable == null ? "" : ExceptionUtil.getErrorMessage(throwable, Integer.MAX_VALUE));
  }

  private static String describeThrowable(Throwable throwable, String fallback) {
    if (throwable == null) {
      return fallback;
    }
    String message = throwable.getMessage();
    return message == null
        ? throwable.getClass().getName()
        : throwable.getClass().getName() + ": " + message;
  }

  public void optimizingNotNecessary() {
    if (getOptimizingStatus() == OptimizingStatus.IDLE) {
      store()
          .begin()
          .updateState(
              OPTIMIZING_STATE_KEY,
              state -> {
                state.setLastOptimizedSnapshotId(state.getCurrentSnapshotId());
                return state;
              })
          .commit();
    }
  }

  /**
   * Transitions this table from IDLE to PENDING without performing a file scan. Used by the
   * cron-tick scheduler after determining that an optimization type is eligible and necessary. The
   * actual file analysis is deferred to the planner inside {@code OptimizingQueue.planInternal}.
   *
   * @param cronType the optimization type whose cron triggered this transition — stored so that
   *     {@link #completeEmptyProcess(long)} can update the correct per-type timestamp when the
   *     planner determines no work is needed.
   */
  public void markAsPending(OptimizingType cronType) {
    this.pendingCronType = cronType;
    long processId = ID_GENERATOR.generateId();
    long now = System.currentTimeMillis();
    String optimizingTypeName = cronType.name();
    Map<String, String> summary = new HashMap<>();
    summary.put("optimizingType", optimizingTypeName);
    doAs(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcess(
                getTableIdentifier().getId(),
                processId,
                "",
                ProcessStatus.PENDING,
                optimizingTypeName.toUpperCase(),
                ProcessStatus.PENDING.name().toLowerCase(),
                "AMORO",
                0,
                now,
                new HashMap<>(),
                summary));

    store()
        .begin()
        .updateStatusCode(
            code -> {
              if (code == OptimizingStatus.IDLE.getCode()) {
                LOG.info(
                    "{} status changed from idle to pending (cron-triggered, type={})",
                    getTableIdentifier(),
                    cronType);
                return OptimizingStatus.PENDING.getCode();
              }
              return code;
            })
        .updateState(PROCESS_ID_KEY, any -> processId)
        .commit();
  }

  /**
   * Writes a {@link ProcessStatus#SKIPPED} record to the {@code table_process} table so that the UI
   * can show why a cron-triggered optimization did not run. Both the insert and the subsequent
   * update (which sets {@code finish_time} and {@code fail_message}) run in a single transaction so
   * a partial write can never occur.
   *
   * @param type the optimization type whose cron fired
   * @param reason human-readable skip reason
   */
  public void recordSkippedOptimization(OptimizingType type, String reason) {
    long now = System.currentTimeMillis();
    long processId = ID_GENERATOR.generateId();
    Map<String, String> summary = new java.util.HashMap<>();
    summary.put("skipReason", reason);
    summary.put("optimizingType", type.name());
    doAs(
        TableProcessMapper.class,
        mapper -> {
          mapper.insertProcess(
              getTableIdentifier().getId(),
              processId,
              "",
              ProcessStatus.SKIPPED,
              type.name().toUpperCase(),
              ProcessStatus.SKIPPED.name().toLowerCase(),
              "AMORO",
              0,
              now,
              new java.util.HashMap<>(),
              summary);
          mapper.updateProcess(
              getTableIdentifier().getId(),
              processId,
              "",
              ProcessStatus.SKIPPED,
              ProcessStatus.SKIPPED.name().toLowerCase(),
              0,
              now,
              reason,
              new java.util.HashMap<>(),
              summary);
        });
    LOG.info(
        "[cron-skip] table={} type={} skip record persisted, reason: {}",
        getTableIdentifier(),
        type,
        reason);
  }

  /**
   * Records a process of {@code processType} that failed when its cron fired, without starting it.
   * An {@link SnapshotExpiryProcessMapper#PROCESS_TYPE} run goes to {@code
   * snapshot_expiry_process}, a compaction run ({@code MINOR}, {@code MAJOR}, {@code FULL}) to
   * {@code table_process}. The table's state is unchanged, and the run's log gets an error entry
   * with {@code throwable}'s stack trace.
   */
  public void recordFailedProcess(String processType, String reason, Throwable throwable) {
    long now = System.currentTimeMillis();
    long processId = ID_GENERATOR.generateId();
    long tableId = getTableIdentifier().getId();
    if (SnapshotExpiryProcessMapper.PROCESS_TYPE.equals(processType)) {
      doAs(
          SnapshotExpiryProcessMapper.class,
          mapper ->
              mapper.insert(processId, tableId, ProcessStatus.FAILED, 0, now, now, reason, null));
    } else {
      Map<String, String> summary = new HashMap<>();
      summary.put("optimizingType", processType);
      doAs(
          TableProcessMapper.class,
          mapper -> {
            mapper.insertProcess(
                tableId,
                processId,
                "",
                ProcessStatus.FAILED,
                processType,
                ProcessStatus.FAILED.name().toLowerCase(),
                "AMORO",
                0,
                now,
                new HashMap<>(),
                summary);
            mapper.updateProcess(
                tableId,
                processId,
                "",
                ProcessStatus.FAILED,
                ProcessStatus.FAILED.name().toLowerCase(),
                0,
                now,
                reason,
                new HashMap<>(),
                summary);
          });
    }
    LOG.warn("[cron-fail] table={} type={} failed: {}", getTableIdentifier(), processType, reason);
    appendDriverLogEntry(processId, "ERROR", describeThrowable(throwable, reason), throwable);
    LogWriter.get()
        .upload(
            SnapshotExpiryProcessMapper.PROCESS_TYPE.equals(processType)
                ? LogType.CLEANUP
                : LogType.OPTIMIZATION,
            processId);
  }

  public void beginCommitting() {
    OptimizingStatus originalStatus = getOptimizingStatus();
    store().begin().updateStatusCode(code -> OptimizingStatus.COMMITTING.getCode()).commit();
  }

  @Override
  public void unregisterMetric() {
    tableSummaryMetrics.unregister();
    orphanFilesCleaningMetrics.unregister();
    optimizingMetrics.unregister();
  }

  @Override
  public void dispose() {
    unregisterMetric();
    store()
        .synchronizedInvoke(
            () -> {
              Optional.ofNullable(optimizingProcess).ifPresent(process -> process.close(false));
            });
    super.dispose();
  }

  private long getQuotaTime() {
    long calculatingEndTime = System.currentTimeMillis();
    long calculatingStartTime = calculatingEndTime - FusionServiceConstants.QUOTA_LOOK_BACK_TIME;
    taskQuotas.removeIf(task -> task.checkExpired(calculatingStartTime));
    long finishedTaskQuotaTime =
        taskQuotas.stream()
            .mapToLong(taskQuota -> taskQuota.getQuotaTime(calculatingStartTime))
            .sum();
    return optimizingProcess == null
        ? finishedTaskQuotaTime
        : finishedTaskQuotaTime
            + optimizingProcess.getRunningQuotaTime(calculatingStartTime, calculatingEndTime);
  }

  private int getThreadCount() {
    List<OptimizerInstance> instances = getAs(OptimizerMapper.class, OptimizerMapper::selectAll);
    if (instances == null || instances.isEmpty()) {
      return 1;
    }
    String groupName = getGroupName();
    return Math.max(
        instances.stream()
            .filter(instance -> Objects.equals(groupName, instance.getGroupName()))
            .mapToInt(OptimizerInstance::getThreadCount)
            .sum(),
        1);
  }

  private boolean refreshSnapshots(FusionTable fusionTable, TableRuntimeOptimizingState state) {
    OptimizingConfig optimizingConfig = this.getOptimizingConfig();
    if (!optimizingConfig.isEnabled()) {
      return true;
    }

    Table table = fusionTable.table();
    tableSummaryMetrics.refreshSnapshots(table);
    long lastSnapshotId = state.getCurrentSnapshotId();
    long currentSnapshotId = doRefreshSnapshots(table);
    if (currentSnapshotId != lastSnapshotId) {
      LOG.debug(
          "Refreshing table {} with base snapshot id {}", getTableIdentifier(), currentSnapshotId);
      state.setCurrentSnapshotId(currentSnapshotId);
      return true;
    }
    return false;
  }

  private long doRefreshSnapshots(Table table) {
    long currentSnapshotId = Constants.INVALID_SNAPSHOT_ID;
    Snapshot currentSnapshot = IcebergTableUtil.getSnapshot(table, true);
    if (currentSnapshot != null) {
      currentSnapshotId = currentSnapshot.snapshotId();
    }

    optimizingMetrics.nonMaintainedSnapshotTime(currentSnapshot);
    optimizingMetrics.lastOptimizingSnapshotTime(
        IcebergTableUtil.findLatestOptimizingSnapshot(table).orElse(null));

    return currentSnapshotId;
  }
}

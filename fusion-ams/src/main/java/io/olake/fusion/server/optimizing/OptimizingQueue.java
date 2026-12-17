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

package io.olake.fusion.server.optimizing;

import io.olake.fusion.FusionTable;
import io.olake.fusion.OptimizerProperties;
import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.api.OptimizingTaskId;
import io.olake.fusion.api.OptimizingTaskResult;
import io.olake.fusion.exception.OptimizingClosedException;
import io.olake.fusion.exception.PersistenceException;
import io.olake.fusion.exception.TaskNotFoundException;
import io.olake.fusion.optimizing.MetricsSummary;
import io.olake.fusion.optimizing.OptimizingType;
import io.olake.fusion.optimizing.RewriteFilesInput;
import io.olake.fusion.optimizing.RewriteStageTask;
import io.olake.fusion.optimizing.plan.AbstractOptimizingPlanner;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.resource.ResourceGroup;
import io.olake.fusion.server.FusionServiceConstants;
import io.olake.fusion.server.catalog.CatalogManager;
import io.olake.fusion.server.health.RunHealthSummary;
import io.olake.fusion.server.manager.MetricManager;
import io.olake.fusion.server.optimizing.S3LogStore.LogType;
import io.olake.fusion.server.optimizing.TaskRuntime.Status;
import io.olake.fusion.server.persistence.OptimizingProcessState;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.TaskFilesPersistence;
import io.olake.fusion.server.persistence.mapper.OptimizingProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.server.resource.OptimizerInstance;
import io.olake.fusion.server.resource.OptimizerThread;
import io.olake.fusion.server.resource.QuotaProvider;
import io.olake.fusion.server.scheduler.inline.InlineTableExecutors;
import io.olake.fusion.server.scheduler.inline.TableHealthScoreExecutor;
import io.olake.fusion.server.table.DefaultTableRuntime;
import io.olake.fusion.server.utils.Command;
import io.olake.fusion.server.utils.IcebergTableUtil;
import io.olake.fusion.server.utils.OptimizerTaskException;
import io.olake.fusion.server.utils.Telemetry;
import io.olake.fusion.utils.CompatiblePropertyUtil;
import io.olake.fusion.utils.ExceptionUtil;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.iceberg.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class OptimizingQueue extends PersistentBase {

  private static final Logger LOG = LoggerFactory.getLogger(OptimizingQueue.class);

  // why: we insert task runtimes (subtask entries) into db (postgres),
  // it hits the maximum limit of tuples at 65535.
  // so, we run the INSERT query in batches (but in a single transaction, rollback on fail)
  //
  // case: more than 4681 subtasks created, pg limit : 14 * 4681 almost 65535
  private static final int TASK_RUNTIME_INSERT_BATCH_SIZE = 4000;

  private final QuotaProvider quotaProvider;
  private final Queue<TableOptimizingProcess> tableQueue = new LinkedTransferQueue<>();
  private final SchedulingPolicy scheduler;
  private final CatalogManager catalogManager;
  private final Executor planExecutor;
  // Keep all planning table identifiers
  private final Set<ServerTableIdentifier> planningTables = new HashSet<>();
  private final Lock scheduleLock = new ReentrantLock();
  private final Condition planningCompleted = scheduleLock.newCondition();
  private final int maxPlanningParallelism;
  private final OptimizerGroupMetrics metrics;
  private ResourceGroup optimizerGroup;
  private final Map<ServerTableIdentifier, AtomicInteger> optimizingTasksMap =
      new ConcurrentHashMap<>();

  public OptimizingQueue(
      CatalogManager catalogManager,
      ResourceGroup optimizerGroup,
      QuotaProvider quotaProvider,
      Executor planExecutor,
      List<DefaultTableRuntime> tableRuntimeList,
      int maxPlanningParallelism) {
    Preconditions.checkNotNull(optimizerGroup, "Optimizer group can not be null");
    this.planExecutor = planExecutor;
    this.optimizerGroup = optimizerGroup;
    this.quotaProvider = quotaProvider;
    this.scheduler = new SchedulingPolicy(optimizerGroup);
    this.catalogManager = catalogManager;
    this.maxPlanningParallelism = maxPlanningParallelism;
    this.metrics =
        new OptimizerGroupMetrics(
            optimizerGroup.getName(), MetricManager.getInstance().getGlobalRegistry(), this);
    this.metrics.register();
    tableRuntimeList.forEach(this::initTableRuntime);
  }

  private void initTableRuntime(DefaultTableRuntime tableRuntime) {
    // Recover tables stranded in PLANNING: mark process FAILED then IDLE for re-scheduling
    if (tableRuntime.getOptimizingStatus() == OptimizingStatus.PLANNING) {
      LOG.warn(
          "Found orphaned PLANNING status for table {} on startup; marking process failed for re-scheduling.",
          tableRuntime.getTableIdentifier());
      tableRuntime.planFailed(
          "orphaned PLANNING on AMS startup; process marked failed for re-schedule", null);
    }

    TableOptimizingProcess process = null;
    if (tableRuntime.getOptimizingStatus().isProcessing() && tableRuntime.getProcessId() != 0) {
      TableProcessMeta meta =
          getAs(
              TableProcessMapper.class,
              mapper -> mapper.getProcessMeta(tableRuntime.getProcessId()));
      OptimizingProcessState state =
          getAs(
              OptimizingProcessMapper.class,
              mapper -> mapper.getProcessState(tableRuntime.getProcessId()));
      process = new TableOptimizingProcess(tableRuntime, meta, state);
      if (process.isRecoveryFailed()) {
        // The stored task data could not be read; the process is already closed and the table
        // is IDLE, so its next cron plans it again.
        process = null;
      } else {
        tableRuntime.recover(process);
      }
    }

    if (tableRuntime.getOptimizingConfig().isEnabled()) {
      tableRuntime.resetTaskQuotas(
          System.currentTimeMillis() - FusionServiceConstants.QUOTA_LOOK_BACK_TIME);
      // Close the committing process to avoid duplicate commit on the table.
      if (tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING) {
        if (process != null) {
          LOG.warn(
              "Close the committing process {} on table {}",
              process.getProcessId(),
              tableRuntime.getTableIdentifier());
          process.close(false);
        }
      }
      if (!tableRuntime.getOptimizingStatus().isProcessing()) {
        scheduler.addTable(tableRuntime);
      } else if (process != null) {
        tableQueue.offer(process);
      }
    } else {
      if (process != null) {
        process.close(false);
      }
    }
  }

  public String getContainerName() {
    return optimizerGroup.getContainer();
  }

  public void refreshTable(DefaultTableRuntime tableRuntime) {
    if (tableRuntime.getOptimizingConfig().isEnabled()
        && !tableRuntime.getOptimizingStatus().isProcessing()) {
      LOG.info(
          "Bind queue {} success with table {}",
          optimizerGroup.getName(),
          tableRuntime.getTableIdentifier());
      tableRuntime.resetTaskQuotas(
          System.currentTimeMillis() - FusionServiceConstants.QUOTA_LOOK_BACK_TIME);
      scheduler.addTable(tableRuntime);
    }
  }

  public void releaseTable(DefaultTableRuntime tableRuntime) {
    scheduler.removeTable(tableRuntime);
    List<OptimizingProcess> processList =
        tableQueue.stream()
            .filter(process -> process.getTableId() == tableRuntime.getTableIdentifier().getId())
            .collect(Collectors.toList());
    for (OptimizingProcess process : processList) {
      process.close(false);
      clearProcess(process);
    }
    LOG.info(
        "Release queue {} with table {}",
        optimizerGroup.getName(),
        tableRuntime.getTableIdentifier());
  }

  private void clearProcess(OptimizingProcess optimizingProcess) {
    tableQueue.removeIf(process -> process.getProcessId() == optimizingProcess.getProcessId());
  }

  public TaskRuntime<?> pollTask(
      OptimizerThread thread, long maxWaitTime, boolean breakQuotaLimit) {
    long deadline = calculateDeadline(maxWaitTime);
    TaskRuntime<?> task = fetchScheduledTask(thread, true);
    while (task == null && waitTask(deadline)) {
      task = fetchScheduledTask(thread, true);
    }
    if (task == null && breakQuotaLimit && planningTables.isEmpty()) {
      task = fetchScheduledTask(thread, false);
    }
    return task;
  }

  public TaskRuntime<?> pollTask(OptimizerThread thread, long maxWaitTime) {
    return pollTask(thread, maxWaitTime, true);
  }

  private long calculateDeadline(long maxWaitTime) {
    long deadline = System.currentTimeMillis() + maxWaitTime;
    return deadline <= 0 ? Long.MAX_VALUE : deadline;
  }

  private boolean waitTask(long waitDeadline) {
    scheduleLock.lock();
    try {
      long currentTime = System.currentTimeMillis();
      scheduleTableIfNecessary(currentTime);
      return waitDeadline > currentTime
          && planningCompleted.await(waitDeadline - currentTime, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      LOG.error("Schedule table interrupted", e);
      return false;
    } finally {
      scheduleLock.unlock();
    }
  }

  private TaskRuntime<?> fetchScheduledTask(OptimizerThread thread, boolean needQuotaChecking) {
    return tableQueue.stream()
        .map(process -> process.poll(thread, needQuotaChecking))
        .filter(Objects::nonNull)
        .findFirst()
        .orElse(null);
  }

  private void scheduleTableIfNecessary(long startTime) {
    if (planningTables.size() < maxPlanningParallelism) {
      Set<ServerTableIdentifier> skipTables = new HashSet<>(planningTables);
      Optional.ofNullable(scheduler.scheduleTable(skipTables))
          .ifPresent(tableRuntime -> triggerAsyncPlanning(tableRuntime, skipTables, startTime));
    }
  }

  private void triggerAsyncPlanning(
      DefaultTableRuntime tableRuntime, Set<ServerTableIdentifier> skipTables, long startTime) {
    LOG.info(
        "Trigger planning table {} by policy {}",
        tableRuntime.getTableIdentifier(),
        scheduler.name());
    planningTables.add(tableRuntime.getTableIdentifier());
    CompletableFuture.supplyAsync(() -> planInternal(tableRuntime), planExecutor)
        .whenComplete(
            (process, throwable) -> {
              if (throwable != null) {
                LOG.error("Failed to plan table {}", tableRuntime.getTableIdentifier(), throwable);
              }
              long currentTime = System.currentTimeMillis();
              scheduleLock.lock();
              try {
                tableRuntime.setLastPlanTime(currentTime);
                planningTables.remove(tableRuntime.getTableIdentifier());
                if (process != null) {
                  tableQueue.offer(process);
                  String skipIds =
                      skipTables.stream()
                          .map(ServerTableIdentifier::getId)
                          .sorted()
                          .map(item -> item + "")
                          .collect(Collectors.joining(","));
                  LOG.info(
                      "Completed planning on table {} with {} tasks with a total cost of {} ms, skipping {} tables.",
                      tableRuntime.getTableIdentifier(),
                      process.getTaskMap().size(),
                      currentTime - startTime,
                      skipTables.size());
                  LOG.debug("Skipped planning table IDs:{}", skipIds);
                } else if (throwable == null) {
                  LOG.info(
                      "Skipping planning table {} with a total cost of {} ms.",
                      tableRuntime.getTableIdentifier(),
                      currentTime - startTime);
                }
                planningCompleted.signalAll();
              } finally {
                scheduleLock.unlock();
              }
            });
  }

  private TableOptimizingProcess planInternal(DefaultTableRuntime tableRuntime) {
    tableRuntime.beginPlanning();
    try {
      ServerTableIdentifier identifier = tableRuntime.getTableIdentifier();
      FusionTable table = catalogManager.loadTable(identifier.getIdentifier());
      AbstractOptimizingPlanner planner =
          IcebergTableUtil.createOptimizingPlanner(
              tableRuntime.refresh(table),
              table,
              getAvailableCore(),
              maxInputSizePerThread(),
              tableRuntime.getProcessId());
      if (planner.isNecessary()) {
        return new TableOptimizingProcess(planner, tableRuntime);
      } else {
        tableRuntime.completeEmptyProcess(planner.getTargetSnapshotId());
        return null;
      }
    } catch (Throwable throwable) {
      LOG.error("Planning table {} failed", tableRuntime.getTableIdentifier(), throwable);
      Telemetry.getInstance()
          .trackFailure(
              Command.PLAN_OPTIMIZING,
              Telemetry.errorSource(catalogManager, tableRuntime.getTableIdentifier()),
              throwable);
      tableRuntime.planFailed(ExceptionUtil.getErrorMessage(throwable, 4000), throwable);
      throw throwable;
    }
  }

  public void ackTask(OptimizingTaskId taskId, OptimizerThread thread) {
    findProcess(taskId).ackTask(taskId, thread);
  }

  public void completeTask(OptimizerThread thread, OptimizingTaskResult result) {
    findProcess(result.getTaskId()).completeTask(thread, result);
  }

  public List<TaskRuntime<?>> collectTasks() {
    return tableQueue.stream()
        .flatMap(p -> p.getTaskMap().values().stream())
        .collect(Collectors.toList());
  }

  public List<TaskRuntime<?>> collectTasks(Predicate<TaskRuntime<?>> predicate) {
    return tableQueue.stream()
        .flatMap(p -> p.getTaskMap().values().stream())
        .filter(predicate)
        .collect(Collectors.toList());
  }

  public void retryTask(TaskRuntime<?> taskRuntime) {
    findProcess(taskRuntime.getTaskId()).resetTask((TaskRuntime<RewriteStageTask>) taskRuntime);
  }

  public ResourceGroup getOptimizerGroup() {
    return optimizerGroup;
  }

  public void updateOptimizerGroup(ResourceGroup optimizerGroup) {
    Preconditions.checkArgument(
        this.optimizerGroup.getName().equals(optimizerGroup.getName()),
        "optimizer group name mismatch");
    this.optimizerGroup = optimizerGroup;
    scheduler.setTableSorterIfNeeded(optimizerGroup);
  }

  public void addOptimizer(OptimizerInstance optimizerInstance) {
    this.metrics.addOptimizer(optimizerInstance);
  }

  public void removeOptimizer(OptimizerInstance optimizerInstance) {
    this.metrics.removeOptimizer(optimizerInstance);
  }

  public void dispose() {
    this.metrics.unregister();
  }

  private TableOptimizingProcess findProcess(OptimizingTaskId taskId) {
    return tableQueue.stream()
        .filter(p -> p.getProcessId() == taskId.getProcessId())
        .findFirst()
        .orElseThrow(() -> new TaskNotFoundException(taskId));
  }

  private double getAvailableCore() {
    // the available core should be at least 1
    return Math.max(quotaProvider.getTotalQuota(optimizerGroup.getName()), 1);
  }

  private long maxInputSizePerThread() {
    return CompatiblePropertyUtil.propertyAsLong(
        optimizerGroup.getProperties(),
        OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD,
        OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT);
  }

  @VisibleForTesting
  SchedulingPolicy getSchedulingPolicy() {
    return scheduler;
  }

  private class TableOptimizingProcess implements OptimizingProcess {

    private final Lock lock = new ReentrantLock();
    private final long processId;
    private final OptimizingType optimizingType;
    private final DefaultTableRuntime tableRuntime;
    private final long planTime;
    private final long targetSnapshotId;
    private final Map<OptimizingTaskId, TaskRuntime<RewriteStageTask>> taskMap = Maps.newHashMap();
    private final Queue<TaskRuntime<RewriteStageTask>> taskQueue = new LinkedList<>();
    private volatile ProcessStatus status = ProcessStatus.RUNNING;
    private volatile String failedReason;
    private long endTime = FusionServiceConstants.INVALID_TIME;
    /** Lazily computed telemetry input size; negative means "not computed yet". */
    private volatile long inputTableSize = -1;

    private Map<String, Long> fromSequence = Maps.newHashMap();
    private Map<String, Long> toSequence = Maps.newHashMap();
    private boolean hasCommitted = false;
    private boolean recoveryFailed = false;
    /**
     * Summary stored for the process: task metrics and health before and after the run (see {@link
     * RunHealthSummary}). Kept as is when a recovered process cannot be recovered.
     */
    private Map<String, String> storedSummary = new HashMap<>();

    public TaskRuntime<?> poll(OptimizerThread thread, boolean needQuotaChecking) {
      try {
        // Wait 10ms here for some light operation like poll/ack
        if (lock.tryLock(10, TimeUnit.MILLISECONDS)) {
          try {
            TaskRuntime<?> task = null;
            if (status != ProcessStatus.KILLED && status != ProcessStatus.FAILED) {
              int actualQuota = getActualQuota();
              int quotaLimit = getQuotaLimit();
              if (!needQuotaChecking || actualQuota < quotaLimit) {
                task = taskQueue.poll();
              }
            }
            if (task != null) {
              optimizingTasksMap
                  .computeIfAbsent(tableRuntime.getTableIdentifier(), k -> new AtomicInteger(0))
                  .incrementAndGet();
              task.schedule(thread);
            }
            return task;
          } finally {
            lock.unlock();
          }
        }
      } catch (InterruptedException e) {
        // ignore it.
      }
      return null;
    }

    public TableOptimizingProcess(
        AbstractOptimizingPlanner planner, DefaultTableRuntime tableRuntime) {
      processId = planner.getProcessId();
      this.tableRuntime = tableRuntime;
      optimizingType = planner.getOptimizingType();
      planTime = planner.getPlanTime();
      targetSnapshotId = planner.getTargetSnapshotId();
      loadTaskRuntimes(planner.planTasks());
      fromSequence = planner.getFromSequence();
      toSequence = planner.getToSequence();
      String healthBefore = RunHealthSummary.encode(tableRuntime.getTableHealth());
      if (healthBefore != null) {
        storedSummary.put(RunHealthSummary.HEALTH_BEFORE, healthBefore);
      }
      beginAndPersistProcess();
    }

    public TableOptimizingProcess(
        DefaultTableRuntime tableRuntime,
        TableProcessMeta processMeta,
        OptimizingProcessState processState) {
      this.tableRuntime = tableRuntime;
      processId = tableRuntime.getProcessId();
      optimizingType = OptimizingType.valueOf(processMeta.getProcessType());
      targetSnapshotId = processState.getTargetSnapshotId();
      planTime = processMeta.getCreateTime();
      if (processState.getFromSequence() != null) {
        fromSequence = processState.getFromSequence();
      }
      if (processState.getToSequence() != null) {
        toSequence = processState.getToSequence();
      }
      this.status = processMeta.getStatus();
      if (processMeta.getSummary() != null) {
        storedSummary = new HashMap<>(processMeta.getSummary());
      }
      if (this.status != ProcessStatus.KILLED) {
        tableRuntime.recover(this);
      }
      loadTaskRuntimes(this);
    }

    private int getQuotaLimit() {
      double targetQuota = tableRuntime.getOptimizingConfig().getTargetQuota();
      return targetQuota > 1
          ? (int) targetQuota
          : (int) Math.ceil(targetQuota * getAvailableCore());
    }

    @Override
    public long getTableId() {
      return tableRuntime.getTableIdentifier().getId();
    }

    @Override
    public long getProcessId() {
      return processId;
    }

    @Override
    public OptimizingType getOptimizingType() {
      return optimizingType;
    }

    @Override
    public ProcessStatus getStatus() {
      return status;
    }

    @Override
    public void close(boolean needCommit) {
      boolean completed = false;
      lock.lock();
      try {
        if (this.status != ProcessStatus.RUNNING) {
          return;
        }
        if (tableRuntime.isAllowPartialCommit() && needCommit) {
          tableRuntime.beginCommitting();
        } else {
          this.status = ProcessStatus.CLOSED;
          this.endTime = System.currentTimeMillis();
          persistAndSetCompleted(false);
          trackCompleted();
          appendFailureEntry();
          completed = true;
        }
      } finally {
        lock.unlock();
      }
      if (completed) {
        LogWriter.get().upload(LogType.OPTIMIZATION, processId);
      }
    }

    private void ackTask(OptimizingTaskId taskId, OptimizerThread thread) {
      TaskRuntime<?> taskRuntime = getTaskRuntime(taskId);
      lock.lock();
      try {
        taskRuntime.ack(thread);
      } finally {
        lock.unlock();
      }
    }

    private void completeTask(OptimizerThread thread, OptimizingTaskResult result) {
      TaskRuntime<?> taskRuntime = getTaskRuntime(result.getTaskId());
      lock.lock();
      try {
        taskRuntime.complete(thread, result);
      } finally {
        lock.unlock();
      }
    }

    private TaskRuntime<?> getTaskRuntime(OptimizingTaskId taskId) {
      TaskRuntime<?> taskRuntime = getTaskMap().get(taskId);
      if (taskRuntime == null) {
        throw new TaskNotFoundException(taskId);
      }
      return taskRuntime;
    }

    private void acceptResult(TaskRuntime<?> taskRuntime) {
      boolean completed = false;
      lock.lock();
      try {
        optimizingTasksMap.computeIfPresent(
            tableRuntime.getTableIdentifier(),
            (k, v) -> {
              if (v.get() > 0) {
                v.decrementAndGet();
              }
              return v;
            });
        try {
          tableRuntime.addTaskQuota(taskRuntime.getCurrentQuota());
        } catch (Throwable throwable) {
          LOG.warn(
              "{} failed to add task quota {}, ignore it",
              tableRuntime.getTableIdentifier(),
              taskRuntime.getTaskId(),
              throwable);
        }
        // task cancel means persistAndSetCompleted has been called
        if (taskRuntime.getStatus() == TaskRuntime.Status.CANCELED) {
          return;
        }
        if (isClosed()) {
          throw new OptimizingClosedException(processId);
        }
        if (taskRuntime.getStatus() == TaskRuntime.Status.SUCCESS) {
          // the lock of TableOptimizingProcess makes it thread-safe
          if (allTasksPrepared()
              && tableRuntime.getOptimizingStatus().isProcessing()
              && tableRuntime.getOptimizingStatus() != OptimizingStatus.COMMITTING) {
            tableRuntime.beginCommitting();
          }
        } else if (taskRuntime.getStatus() == TaskRuntime.Status.FAILED) {
          if (taskRuntime.getRetry()
              < tableRuntime.getOptimizingConfig().getMaxExecuteRetryCount()) {
            LOG.info(
                "Put task {} to retry queue, because {}",
                taskRuntime.getTaskId(),
                taskRuntime.getFailReason());
            retryTask(taskRuntime);
          } else {
            Telemetry.getInstance()
                .trackFailure(
                    Command.EXECUTE_OPTIMIZING,
                    Telemetry.errorSource(catalogManager, tableRuntime.getTableIdentifier()),
                    new OptimizerTaskException(taskRuntime.getFailReason()));
            if (tableRuntime.isAllowPartialCommit()
                && tableRuntime.getOptimizingStatus().isProcessing()
                && tableRuntime.getOptimizingStatus() != OptimizingStatus.COMMITTING) {
              LOG.info(
                  "Task {} has reached the max execute retry count. Process {} cancels unfinished tasks and commits SUCCESS tasks.",
                  taskRuntime.getTaskId(),
                  processId);
              failedReason = taskRuntime.getFailReason();
              tableRuntime.beginCommitting();
            } else {
              LOG.info(
                  "Task {} has reached the max execute retry count. Process {} failed.",
                  taskRuntime.getTaskId(),
                  processId);
              this.failedReason = taskRuntime.getFailReason();
              this.status = ProcessStatus.FAILED;
              this.endTime = taskRuntime.getEndTime();
              persistAndSetCompleted(false);
              trackCompleted();
              appendFailureEntry();
              completed = true;
            }
          }
        }
      } finally {
        lock.unlock();
      }
      if (completed) {
        LogWriter.get().upload(LogType.OPTIMIZATION, processId);
      }
    }

    private void resetTask(TaskRuntime<RewriteStageTask> taskRuntime) {
      lock.lock();
      try {
        taskRuntime.reset();
        taskQueue.add(taskRuntime);
      } finally {
        lock.unlock();
      }
    }

    @Override
    public boolean isClosed() {
      return status == ProcessStatus.KILLED;
    }

    @Override
    public long getPlanTime() {
      return planTime;
    }

    @Override
    public long getDuration() {
      long dur =
          endTime == FusionServiceConstants.INVALID_TIME
              ? System.currentTimeMillis() - planTime
              : endTime - planTime;
      return Math.max(0, dur);
    }

    @Override
    public long getTargetSnapshotId() {
      return targetSnapshotId;
    }

    public String getFailedReason() {
      return failedReason;
    }

    private Map<OptimizingTaskId, TaskRuntime<RewriteStageTask>> getTaskMap() {
      return taskMap;
    }

    /**
     * if all tasks are Prepared
     *
     * @return true if tasks is not empty and all Prepared
     */
    private boolean allTasksPrepared() {
      if (!taskMap.isEmpty()) {
        return taskMap.values().stream().allMatch(t -> t.getStatus() == TaskRuntime.Status.SUCCESS);
      }
      return false;
    }

    /**
     * Get optimizeRuntime.
     *
     * @return -
     */
    @Override
    public long getRunningQuotaTime(long calculatingStartTime, long calculatingEndTime) {
      return taskMap.values().stream()
          .filter(t -> !t.finished())
          .mapToLong(task -> task.getQuotaTime(calculatingStartTime, calculatingEndTime))
          .sum();
    }

    public int getActualQuota() {
      return optimizingTasksMap
          .getOrDefault(tableRuntime.getTableIdentifier(), new AtomicInteger(0))
          .get();
    }

    @Override
    public void commit() {
      List<TaskRuntime<RewriteStageTask>> successTasks =
          taskMap.values().stream()
              .filter(task -> task.getStatus() == Status.SUCCESS)
              .collect(Collectors.toList());
      LOG.debug(
          "{} get {} tasks of {} partitions to commit",
          tableRuntime.getTableIdentifier(),
          successTasks.size(),
          successTasks.stream()
              .map(task -> task.getTaskDescriptor().getPartition())
              .distinct()
              .count());

      boolean processCompleted = false;
      lock.lock();
      try {
        if (hasCommitted) {
          LOG.warn("{} has already committed, give up", tableRuntime.getTableIdentifier());
          boolean completed = false;
          try {
            persistAndSetCompleted(status == ProcessStatus.SUCCESS);
            trackCompleted();
            completed = true;
          } catch (Exception ignored) {
          }
          if (completed) {
            appendFailureEntry();
            processCompleted = true;
          }
          throw new IllegalStateException("repeat commit, and last error " + failedReason);
        }
        try {
          hasCommitted = true;
          FusionTable committedTable = loadTable();
          Snapshot committed =
              new IcebergTableCommit(targetSnapshotId, committedTable, taskMap.values()).commit();
          recordCommittedSnapshot(committed);
          if (allTasksPrepared()) {
            status = ProcessStatus.SUCCESS;
          } else if (taskMap.values().stream()
              .anyMatch(task -> task.getStatus() == TaskRuntime.Status.FAILED)) {
            status = ProcessStatus.FAILED;
          } else {
            status = ProcessStatus.CLOSED;
          }
          endTime = System.currentTimeMillis();
          persistAndSetCompleted(status == ProcessStatus.SUCCESS);
          trackCompleted();
          if (status == ProcessStatus.SUCCESS) {
            checkHealth();
          }
        } catch (PersistenceException e) {
          LOG.warn(
              "{} failed to persist process completed, will retry next commit",
              tableRuntime.getTableIdentifier(),
              e);
          return;
        } catch (Throwable t) {
          LOG.error("{} Commit optimizing failed ", tableRuntime.getTableIdentifier(), t);
          Telemetry.getInstance()
              .trackFailure(
                  Command.COMMIT_OPTIMIZING,
                  Telemetry.errorSource(catalogManager, tableRuntime.getTableIdentifier()),
                  t);
          status = ProcessStatus.FAILED;
          failedReason = ExceptionUtil.getErrorMessage(t, 4000);
          endTime = System.currentTimeMillis();
          persistAndSetCompleted(false);
          trackCompleted();
        }
        // Outside the try: a failed write must not be taken for a failed commit.
        appendFailureEntry();
        processCompleted = true;
      } finally {
        lock.unlock();
        // After the unlock, so the upload never holds the process lock. In the finally, so it also
        // runs when a repeat commit throws.
        if (processCompleted) {
          LogWriter.get().upload(LogType.OPTIMIZATION, processId);
        }
      }
    }

    private void trackCompleted() {
      try {
        Telemetry.getInstance()
            .trackOptimizationCompleted(
                optimizingType,
                inputTableSize(),
                telemetryStatus(),
                getDuration(),
                quotaProvider.getTotalQuota(optimizerGroup.getName()));
      } catch (Throwable t) {
        LOG.debug("Failed to track optimization completed for process {}", processId, t);
      }
    }

    private String telemetryStatus() {
      switch (status) {
        case SUCCESS:
          return "SUCCESS";
        case CLOSED:
          return "CANCELLED";
        default:
          return "FAILED";
      }
    }

    @Override
    public MetricsSummary getSummary() {
      List<MetricsSummary> taskSummaries =
          taskMap.values().stream()
              .map(TaskRuntime::getTaskDescriptor)
              .map(RewriteStageTask::getSummary)
              .collect(Collectors.toList());

      return new MetricsSummary(taskSummaries);
    }

    private FusionTable loadTable() {
      return catalogManager.loadTable(tableRuntime.getTableIdentifier().getIdentifier());
    }

    /** The summary to store: metrics of the tasks, plus health before and after the run. */
    private Map<String, String> processSummary() {
      Map<String, String> summary = getSummary().summaryAsMap(false);
      summary.putAll(RunHealthSummary.healthKeys(storedSummary));
      return summary;
    }

    // the snapshot the commit made, kept with the run
    private void recordCommittedSnapshot(Snapshot snapshot) {
      if (snapshot != null) {
        storedSummary.put(
            RunHealthSummary.COMMITTED_SNAPSHOT, String.valueOf(snapshot.snapshotId()));
      }
    }

    // Best effort, once the run is saved: a health check now rather than at its next interval,
    // which writes the run's health-after
    private void checkHealth() {
      try {
        TableHealthScoreExecutor healthExecutor =
            InlineTableExecutors.getInstance().getTableHealthScoreExecutor();
        if (healthExecutor != null) {
          healthExecutor.checkAsync(tableRuntime);
        }
      } catch (Throwable t) {
        LOG.warn("{} failed to ask for a health check", tableRuntime.getTableIdentifier(), t);
      }
    }

    private void beginAndPersistProcess() {
      doAsTransaction(
          () ->
              doAs(
                  TableProcessMapper.class,
                  mapper ->
                      mapper.updateProcess(
                          tableRuntime.getTableIdentifier().getId(),
                          processId,
                          "",
                          status,
                          tableRuntime.getOptimizingStatus().name().toLowerCase(),
                          0,
                          0L,
                          "",
                          new HashMap<>(),
                          processSummary())),
          () ->
              doAs(
                  TableProcessMapper.class,
                  mapper ->
                      mapper.updateProcessType(
                          tableRuntime.getTableIdentifier().getId(),
                          processId,
                          optimizingType.name().toUpperCase())),
          () ->
              doAs(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.insertInternalProcessState(
                          tableRuntime.getTableIdentifier().getId(),
                          processId,
                          targetSnapshotId,
                          fromSequence,
                          toSequence)),
          () ->
              Lists.partition(Lists.newArrayList(taskMap.values()), TASK_RUNTIME_INSERT_BATCH_SIZE)
                  .forEach(
                      taskRuntimes ->
                          doAs(
                              OptimizingProcessMapper.class,
                              mapper -> mapper.insertTaskRuntimes(taskRuntimes))),
          () -> TaskFilesPersistence.persistTaskInputs(processId, taskMap.values()),
          () -> tableRuntime.beginProcess(this));
      trackStarted();
    }

    private void trackStarted() {
      try {
        Telemetry.getInstance().trackOptimizationStarted(optimizingType, inputTableSize());
      } catch (Throwable t) {
        LOG.debug("Failed to track optimization started for process {}", processId, t);
      }
    }

    /**
     * Input file statistics are fixed once the process is planned, so the value is computed at most
     * once per process instead of rebuilding the whole {@link MetricsSummary} on every event.
     */
    private long inputTableSize() {
      long cached = inputTableSize;
      if (cached >= 0) {
        return cached;
      }
      long size = 0;
      try {
        MetricsSummary summary = getSummary();
        if (summary != null && summary.getInputFilesStatistics() != null) {
          size = summary.getInputFilesStatistics().getTotalSize();
        }
      } catch (Throwable t) {
        LOG.debug("Failed to compute input table size for telemetry, process {}", processId, t);
      }
      inputTableSize = size;
      return size;
    }

    private void persistAndSetCompleted(boolean success) {
      doAsTransaction(
          () -> {
            if (!success) {
              cancelTasks();
            }
          },
          () ->
              doAs(
                  TableProcessMapper.class,
                  mapper ->
                      mapper.updateProcess(
                          tableRuntime.getTableIdentifier().getId(),
                          processId,
                          "",
                          status,
                          tableRuntime.getOptimizingStatus().name().toLowerCase(),
                          0,
                          System.currentTimeMillis(),
                          getFailedReason(),
                          new HashMap<>(),
                          processSummary())),
          () -> tableRuntime.completeProcess(success),
          () -> clearProcess(this));
    }

    // Called once the process is persisted as completed. Best effort: may run inside an outer
    // transaction (completeTask), so it must not throw. The reason is also in failedReason.
    private void appendFailureEntry() {
      if (status != ProcessStatus.SUCCESS && failedReason != null) {
        tableRuntime.appendDriverLogEntry(processId, "ERROR", failedReason, null);
      }
    }

    private void cancelTasks() {
      taskMap.values().forEach(TaskRuntime::tryCanceling);
    }

    /**
     * Loads the stored tasks of a recovered process with their inputs. When they cannot be read,
     * for example inputs written by an earlier release in another format, the process is closed
     * without a commit: its tasks are canceled, the process is CLOSED with the reason, and the
     * table becomes IDLE. Nothing is committed, so the Iceberg table is unchanged; files an
     * optimizer already wrote for the process become orphan files.
     */
    private void loadTaskRuntimes(OptimizingProcess optimizingProcess) {
      List<TaskRuntime<RewriteStageTask>> taskRuntimes = Collections.emptyList();
      try {
        taskRuntimes =
            getAs(
                OptimizingProcessMapper.class,
                mapper ->
                    mapper.selectTaskRuntimes(
                        tableRuntime.getTableIdentifier().getId(), processId));
        Map<Integer, RewriteFilesInput> inputs = TaskFilesPersistence.loadTaskInputs(processId);
        for (TaskRuntime<RewriteStageTask> taskRuntime : taskRuntimes) {
          if (inputs.get(taskRuntime.getTaskId().getTaskId()) == null) {
            throw new IllegalStateException("No stored input for task " + taskRuntime.getTaskId());
          }
        }
        taskRuntimes.forEach(
            taskRuntime -> {
              taskRuntime.getCompletedFuture().whenCompleted(() -> acceptResult(taskRuntime));
              taskRuntime
                  .getTaskDescriptor()
                  .setInput(inputs.get(taskRuntime.getTaskId().getTaskId()));
              taskMap.put(taskRuntime.getTaskId(), taskRuntime);
              if (taskRuntime.getStatus() == TaskRuntime.Status.PLANNED) {
                taskQueue.offer(taskRuntime);
              } else if (taskRuntime.getStatus() == TaskRuntime.Status.FAILED) {
                retryTask(taskRuntime);
              }
            });
      } catch (RuntimeException e) {
        if (isDatabaseError(e)) {
          // the data may be fine; fail as before instead of closing the process
          throw e;
        }
        LOG.warn(
            "Cannot load the stored tasks of optimizing process {} of table {}, closing it"
                + " without commit",
            optimizingProcess.getProcessId(),
            tableRuntime.getTableIdentifier(),
            e);
        recoveryFailed = true;
        failedReason =
            "Fusion could not read the stored tasks of this run after a restart, so the run was"
                + " closed without changing the table: "
                + ExceptionUtil.getErrorMessage(e, 3000);
        closeUnrecoverable(taskRuntimes);
      }
    }

    /**
     * Ends a recovered process whose tasks cannot be read, whatever its stored status, so the table
     * does not stay in an optimizing status without a process.
     */
    private void closeUnrecoverable(List<TaskRuntime<RewriteStageTask>> storedTasks) {
      lock.lock();
      try {
        if (!tableRuntime.getOptimizingStatus().isProcessing()
            || tableRuntime.getProcessId() != processId) {
          // Already completed, for example a SUCCESS process that recover() completed.
          return;
        }
        if (status == ProcessStatus.KILLED) {
          // The constructor does not recover a KILLED process; completing it needs the link.
          tableRuntime.recover(this);
        }
        if (status == ProcessStatus.RUNNING) {
          status = ProcessStatus.CLOSED;
        }
        endTime = System.currentTimeMillis();
        // Like persistAndSetCompleted(false), but the tasks have no inputs to summarize, so the
        // process keeps the summary stored when it was planned.
        doAsTransaction(
            () -> storedTasks.forEach(TaskRuntime::tryCanceling),
            () ->
                doAs(
                    TableProcessMapper.class,
                    mapper ->
                        mapper.updateProcess(
                            tableRuntime.getTableIdentifier().getId(),
                            processId,
                            "",
                            status,
                            tableRuntime.getOptimizingStatus().name().toLowerCase(),
                            0,
                            endTime,
                            failedReason,
                            new HashMap<>(),
                            storedSummary)),
            () -> tableRuntime.completeProcess(false),
            () -> clearProcess(this));
        tableRuntime.appendDriverLogEntry(processId, "ERROR", failedReason, null);
        trackCompleted();
      } finally {
        lock.unlock();
      }
    }

    private boolean isDatabaseError(Throwable throwable) {
      for (Throwable t = throwable; t != null; t = t.getCause()) {
        if (t instanceof SQLException) {
          return true;
        }
      }
      return false;
    }

    /** Returns true if the stored tasks of this recovered process could not be read. */
    boolean isRecoveryFailed() {
      return recoveryFailed;
    }

    private void loadTaskRuntimes(List<RewriteStageTask> taskDescriptors) {
      int taskId = 1;
      for (RewriteStageTask taskDescriptor : taskDescriptors) {
        TaskRuntime<RewriteStageTask> taskRuntime =
            new TaskRuntime<>(new OptimizingTaskId(processId, taskId++), taskDescriptor);
        LOG.info(
            "{} plan new task {}, summary {}",
            tableRuntime.getTableIdentifier(),
            taskRuntime.getTaskId(),
            taskRuntime.getSummary());
        taskRuntime.getCompletedFuture().whenCompleted(() -> acceptResult(taskRuntime));
        taskMap.put(taskRuntime.getTaskId(), taskRuntime);
        taskQueue.offer(taskRuntime);
      }
    }
  }
}

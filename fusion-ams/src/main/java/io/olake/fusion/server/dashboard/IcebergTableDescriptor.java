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

package io.olake.fusion.server.dashboard;

import com.github.pagehelper.Page;
import com.github.pagehelper.PageHelper;
import com.github.pagehelper.PageInfo;
import io.olake.fusion.FusionTable;
import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.TableFormat;
import io.olake.fusion.api.CommitMetaProducer;
import io.olake.fusion.data.DataFileType;
import io.olake.fusion.optimizing.MetricsSummary;
import io.olake.fusion.optimizing.OptimizingType;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.process.ProcessTaskStatus;
import io.olake.fusion.server.dashboard.component.reverser.IcebergTableMetaExtract;
import io.olake.fusion.server.dashboard.model.TableBasicInfo;
import io.olake.fusion.server.dashboard.model.TableStatistics;
import io.olake.fusion.server.dashboard.utils.AmsUtil;
import io.olake.fusion.server.dashboard.utils.SnapshotWriter;
import io.olake.fusion.server.dashboard.utils.TableStatCollector;
import io.olake.fusion.server.health.RunHealthSummary;
import io.olake.fusion.server.optimizing.OptimizingStatus;
import io.olake.fusion.server.optimizing.OptimizingTaskMeta;
import io.olake.fusion.server.optimizing.TaskRuntime;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.OptimizingProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableMetaMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import io.olake.fusion.table.TableIdentifier;
import io.olake.fusion.table.TableProperties;
import io.olake.fusion.table.descriptor.AMSColumnInfo;
import io.olake.fusion.table.descriptor.AMSPartitionField;
import io.olake.fusion.table.descriptor.ConsumerInfo;
import io.olake.fusion.table.descriptor.DDLInfo;
import io.olake.fusion.table.descriptor.DDLReverser;
import io.olake.fusion.table.descriptor.FilesStatistics;
import io.olake.fusion.table.descriptor.FormatTableDescriptor;
import io.olake.fusion.table.descriptor.FusionSnapshotsOfTable;
import io.olake.fusion.table.descriptor.OperationType;
import io.olake.fusion.table.descriptor.OptimizingProcessInfo;
import io.olake.fusion.table.descriptor.OptimizingTaskInfo;
import io.olake.fusion.table.descriptor.PartitionBaseInfo;
import io.olake.fusion.table.descriptor.PartitionFileBaseInfo;
import io.olake.fusion.table.descriptor.ServerTableMeta;
import io.olake.fusion.table.descriptor.TableSummary;
import io.olake.fusion.table.descriptor.TagOrBranchInfo;
import io.olake.fusion.utils.PartitionDataFiles;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Iterables;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.IcebergFindFiles;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Descriptor for Mixed-Iceberg and Iceberg format tables. */
public class IcebergTableDescriptor extends PersistentBase implements FormatTableDescriptor {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableDescriptor.class);

  private ExecutorService executorService;

  @Override
  public void withIoExecutor(ExecutorService ioExecutor) {
    this.executorService = ioExecutor;
  }

  @Override
  public List<TableFormat> supportFormat() {
    return Collections.singletonList(TableFormat.ICEBERG);
  }

  @Override
  public ServerTableMeta getTableDetail(FusionTable fusionTable) {
    FusionTable table = fusionTable;
    String tableFormat = decorateTableFormat(fusionTable);
    // set basic info
    TableBasicInfo tableBasicInfo = getTableBasicInfo(table);
    ServerTableMeta serverTableMeta = getServerTableMeta(table);
    long tableSize = 0;
    long tableFileCnt = 0;
    Map<String, Object> baseMetrics = Maps.newHashMap();
    FilesStatistics baseFilesStatistics = tableBasicInfo.getBaseStatistics().getTotalFilesStat();
    Map<String, String> baseSummary = tableBasicInfo.getBaseStatistics().getSummary();
    baseMetrics.put("lastCommitTime", AmsUtil.longOrNull(baseSummary.get("visibleTime")));
    baseMetrics.put("totalSize", AmsUtil.byteToXB(baseFilesStatistics.getTotalSize()));
    baseMetrics.put("fileCount", baseFilesStatistics.getFileCnt());
    baseMetrics.put("averageFileSize", AmsUtil.byteToXB(baseFilesStatistics.getAverageSize()));
    if (tableBasicInfo.getChangeStatistics() == null) {
      baseMetrics.put("baseWatermark", AmsUtil.longOrNull(serverTableMeta.getTableWatermark()));
    } else {
      baseMetrics.put("baseWatermark", AmsUtil.longOrNull(serverTableMeta.getBaseWatermark()));
    }
    tableSize += baseFilesStatistics.getTotalSize();
    tableFileCnt += baseFilesStatistics.getFileCnt();
    serverTableMeta.setBaseMetrics(baseMetrics);

    String averageFileSize = AmsUtil.byteToXB(tableFileCnt == 0 ? 0 : tableSize / tableFileCnt);
    long records = getRecordsOfTable(table);
    TableSummary tableSummary =
        new TableSummary(
            tableFileCnt, AmsUtil.byteToXB(tableSize), averageFileSize, records, tableFormat);
    serverTableMeta.setTableSummary(tableSummary);
    return serverTableMeta;
  }

  private String decorateTableFormat(FusionTable table) {
    StringBuilder sb = new StringBuilder();
    sb.append(AmsUtil.formatString(table.format().name()));
    if (table.format().equals(TableFormat.ICEBERG)) {
      int formatVersion =
          ((HasTableOperations) table.table()).operations().current().formatVersion();
      sb.append("(V");
      sb.append(formatVersion);
      sb.append(")");
    }
    return sb.toString();
  }

  private long getRecordsOfTable(FusionTable fusionTable) {
    long totalRecords = 0L;
    Snapshot latestSnapshot = SnapshotUtil.latestSnapshot(fusionTable.table(), null);
    if (latestSnapshot != null) {
      totalRecords =
          PropertyUtil.propertyAsLong(
              latestSnapshot.summary(), SnapshotSummary.TOTAL_RECORDS_PROP, 0L);
    }
    return totalRecords;
  }

  private Long snapshotIdOfTableRef(Table table, String ref) {
    if (ref == null) {
      ref = SnapshotRef.MAIN_BRANCH;
    }
    Snapshot snapshot = table.snapshot(ref);
    if (snapshot == null) {
      return null;
    }
    return snapshot.snapshotId();
  }

  @Override
  public List<FusionSnapshotsOfTable> getSnapshots(
      FusionTable fusionTable, String ref, OperationType operationType) {
    List<FusionSnapshotsOfTable> snapshotsOfTables = new ArrayList<>();
    List<Pair<Table, Long>> tableAndSnapshotIdList = new ArrayList<>();
    tableAndSnapshotIdList.add(
        Pair.of(fusionTable.table(), snapshotIdOfTableRef(fusionTable.table(), ref)));
    tableAndSnapshotIdList.forEach(
        tableAndSnapshotId -> collectSnapshots(snapshotsOfTables, tableAndSnapshotId));
    List<FusionSnapshotsOfTable> result =
        snapshotsOfTables.stream()
            .filter(s -> validOperationType(s, operationType))
            .sorted((o1, o2) -> Long.compare(o2.getCommitTime(), o1.getCommitTime()))
            .collect(Collectors.toList());
    // after the filter, which needs the stamp Fusion put on its own commits
    boolean olakeCreated = fusionTable.table().properties().containsKey(TableProperties.OLAKE_2PC);
    result.forEach(s -> s.setProducer(SnapshotWriter.of(s.getProducer(), olakeCreated).name()));
    return result;
  }

  private boolean validOperationType(FusionSnapshotsOfTable snapshot, OperationType operationType) {
    switch (operationType) {
      case ALL:
        return true;
      case OPTIMIZING:
        return CommitMetaProducer.OPTIMIZE.name().equals(snapshot.getProducer());
      case NON_OPTIMIZING:
        return !CommitMetaProducer.OPTIMIZE.name().equals(snapshot.getProducer());
      default:
        throw new IllegalArgumentException(
            "invalid operation: " + operationType + ", only support all/optimizing/non-optimizing");
    }
  }

  private void collectSnapshots(
      List<FusionSnapshotsOfTable> snapshotsOfTables, Pair<Table, Long> tableAndSnapshotId) {
    Table table = tableAndSnapshotId.getLeft();
    Long snapshotId = tableAndSnapshotId.getRight();
    if (snapshotId != null) {
      SnapshotUtil.ancestorsOf(snapshotId, table::snapshot)
          .forEach(
              snapshot -> {
                Map<String, String> summary = snapshot.summary();
                if (summary.containsKey(
                    io.olake.fusion.op.SnapshotSummary.TRANSACTION_BEGIN_SIGNATURE)) {
                  return;
                }
                FusionSnapshotsOfTable amoroSnapshotsOfTable = new FusionSnapshotsOfTable();
                amoroSnapshotsOfTable.setSnapshotId(String.valueOf(snapshot.snapshotId()));
                int fileCount =
                    PropertyUtil.propertyAsInt(summary, SnapshotSummary.TOTAL_DELETE_FILES_PROP, 0)
                        + PropertyUtil.propertyAsInt(
                            summary, SnapshotSummary.TOTAL_DATA_FILES_PROP, 0);
                amoroSnapshotsOfTable.setFileCount(fileCount);
                amoroSnapshotsOfTable.setFileSize(
                    PropertyUtil.propertyAsLong(summary, SnapshotSummary.ADDED_FILE_SIZE_PROP, 0L)
                        + PropertyUtil.propertyAsLong(
                            summary, SnapshotSummary.REMOVED_FILE_SIZE_PROP, 0L));
                long totalRecords =
                    PropertyUtil.propertyAsLong(summary, SnapshotSummary.TOTAL_RECORDS_PROP, 0L);
                amoroSnapshotsOfTable.setRecords(totalRecords);
                amoroSnapshotsOfTable.setCommitTime(snapshot.timestampMillis());
                amoroSnapshotsOfTable.setOperation(snapshot.operation());
                amoroSnapshotsOfTable.setProducer(
                    PropertyUtil.propertyAsString(
                        summary,
                        io.olake.fusion.op.SnapshotSummary.SNAPSHOT_PRODUCER,
                        io.olake.fusion.op.SnapshotSummary.SNAPSHOT_PRODUCER_DEFAULT));

                // normalize summary
                Map<String, String> normalizeSummary = Maps.newHashMap(summary);
                normalizeSummary.computeIfPresent(
                    SnapshotSummary.TOTAL_FILE_SIZE_PROP,
                    (k, v) -> AmsUtil.byteToXB(Long.parseLong(summary.get(k))));
                normalizeSummary.computeIfPresent(
                    SnapshotSummary.ADDED_FILE_SIZE_PROP,
                    (k, v) -> AmsUtil.byteToXB(Long.parseLong(summary.get(k))));
                normalizeSummary.computeIfPresent(
                    SnapshotSummary.REMOVED_FILE_SIZE_PROP,
                    (k, v) -> AmsUtil.byteToXB(Long.parseLong(summary.get(k))));
                amoroSnapshotsOfTable.setSummary(normalizeSummary);

                // Metric in chart
                Map<String, String> recordsSummaryForChat = new HashMap<>();
                recordsSummaryForChat.put("total-records", totalRecords + "");
                recordsSummaryForChat.put(
                    "eq-delete-records", summary.get(SnapshotSummary.TOTAL_EQ_DELETES_PROP));
                recordsSummaryForChat.put(
                    "pos-delete-records", summary.get(SnapshotSummary.TOTAL_POS_DELETES_PROP));
                amoroSnapshotsOfTable.setRecordsSummaryForChart(recordsSummaryForChat);

                Map<String, String> filesSummaryForChat = new HashMap<>();
                filesSummaryForChat.put(
                    "data-files", summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP));
                filesSummaryForChat.put(
                    "delete-files", summary.get(SnapshotSummary.TOTAL_DELETE_FILES_PROP));
                filesSummaryForChat.put("total-files", fileCount + "");
                amoroSnapshotsOfTable.setFilesSummaryForChart(filesSummaryForChat);

                snapshotsOfTables.add(amoroSnapshotsOfTable);
              });
    }
  }

  @Override
  public List<PartitionFileBaseInfo> getSnapshotDetail(
      FusionTable fusionTable, String snapshotId, @Nullable String ref) {
    List<PartitionFileBaseInfo> result = new ArrayList<>();
    long commitId = Long.parseLong(snapshotId);
    Snapshot snapshot = fusionTable.table().snapshot(commitId);
    if (snapshot == null) {
      throw new IllegalArgumentException(
          "unknown snapshot " + snapshotId + " of " + fusionTable.id());
    }
    final long snapshotTime = snapshot.timestampMillis();
    snapshot
        .addedDataFiles(fusionTable.io())
        .forEach(
            f ->
                result.add(
                    new PartitionFileBaseInfo(
                        snapshotId,
                        DataFileType.ofContentId(f.content().id()).name(),
                        snapshotTime,
                        fusionTable.table().specs().get(f.specId()).partitionToPath(f.partition()),
                        f.path().toString(),
                        f.fileSizeInBytes(),
                        "add")));
    snapshot
        .removedDataFiles(fusionTable.io())
        .forEach(
            f ->
                result.add(
                    new PartitionFileBaseInfo(
                        snapshotId,
                        DataFileType.ofContentId(f.content().id()).name(),
                        snapshotTime,
                        fusionTable.table().specs().get(f.specId()).partitionToPath(f.partition()),
                        f.path().toString(),
                        f.fileSizeInBytes(),
                        "remove")));
    snapshot
        .addedDeleteFiles(fusionTable.io())
        .forEach(
            f ->
                result.add(
                    new PartitionFileBaseInfo(
                        snapshotId,
                        DataFileType.ofContentId(f.content().id()).name(),
                        snapshotTime,
                        fusionTable.table().specs().get(f.specId()).partitionToPath(f.partition()),
                        f.path().toString(),
                        f.fileSizeInBytes(),
                        "add")));
    snapshot
        .removedDeleteFiles(fusionTable.io())
        .forEach(
            f ->
                result.add(
                    new PartitionFileBaseInfo(
                        snapshotId,
                        DataFileType.ofContentId(f.content().id()).name(),
                        snapshotTime,
                        fusionTable.table().specs().get(f.specId()).partitionToPath(f.partition()),
                        f.path().toString(),
                        f.fileSizeInBytes(),
                        "remove")));
    return result;
  }

  @Override
  public List<DDLInfo> getTableOperations(FusionTable fusionTable) {
    Table table = fusionTable.table();

    IcebergTableMetaExtract extract = new IcebergTableMetaExtract();
    DDLReverser<Table> ddlReverser = new DDLReverser<>(extract);
    return ddlReverser.reverse(table, fusionTable.id());
  }

  @Override
  public List<PartitionBaseInfo> getTablePartitions(FusionTable fusionTable) {
    Table table = fusionTable.table();
    Map<Integer, PartitionSpec> specs = table.specs();
    if (!hasPartitionedSpec(specs)) {
      return new ArrayList<>();
    }

    // Iceberg's PARTITIONS table can merge identical tuples from different specs.
    if (specs.size() > 1) {
      return collectPartitionsFromFileScan(table);
    }
    return collectPartitionsFromTable(table);
  }

  private static boolean hasPartitionedSpec(Map<Integer, PartitionSpec> specs) {
    return specs.values().stream().anyMatch(PartitionSpec::isPartitioned);
  }

  /**
   * Collect partition information from an Iceberg table using the PARTITIONS metadata table. This
   * is much more efficient than scanning all data files, especially for tables with many files.
   *
   * @param table The Iceberg table to collect partitions from
   * @return List of partition information
   */
  private List<PartitionBaseInfo> collectPartitionsFromTable(Table table) {
    List<PartitionBaseInfo> partitions = new ArrayList<>();

    try {
      Preconditions.checkArgument(
          table instanceof HasTableOperations, "table must support table operations");
      TableOperations ops = ((HasTableOperations) table).operations();

      // Use PARTITIONS metadata table for efficient partition statistics
      Table partitionsTable =
          MetadataTableUtils.createMetadataTableInstance(
              ops,
              table.name(),
              table.name() + "#" + MetadataTableType.PARTITIONS.name(),
              MetadataTableType.PARTITIONS);

      TableScan scan = partitionsTable.newScan();
      try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
        CloseableIterable<CloseableIterable<StructLike>> transform =
            CloseableIterable.transform(tasks, task -> task.asDataTask().rows());

        try (CloseableIterable<StructLike> rows = CloseableIterable.concat(transform)) {
          for (StructLike row : rows) {
            PartitionBaseInfo partitionInfo = new PartitionBaseInfo();

            // Get partition field - it's a struct
            StructLike partition = row.get(0, StructLike.class);
            int specId = row.get(1, Integer.class);

            // Convert partition struct to path string
            PartitionSpec spec = table.specs().get(specId);
            String partitionPath = spec.partitionToPath(partition);

            partitionInfo.setPartition(partitionPath);
            partitionInfo.setSpecId(specId);

            // Get file statistics from the partition metadata table
            // Schema: partition, spec_id, record_count, file_count,
            // total_data_file_size_in_bytes,
            // position_delete_record_count, position_delete_file_count,
            // equality_delete_record_count, equality_delete_file_count,
            // last_updated_at, last_updated_snapshot_id
            Integer dataFileCount = row.get(3, Integer.class);
            Long totalDataFileSize = row.get(4, Long.class);
            Integer posDeleteFileCount = row.get(6, Integer.class);
            Integer eqDeleteFileCount = row.get(8, Integer.class);
            Long lastUpdatedAt = row.get(9, Long.class);

            // Total file count = data files + position delete files + equality delete files
            int totalFileCount =
                (dataFileCount != null ? dataFileCount : 0)
                    + (posDeleteFileCount != null ? posDeleteFileCount : 0)
                    + (eqDeleteFileCount != null ? eqDeleteFileCount : 0);
            partitionInfo.setFileCount(totalFileCount);
            // TODO: Iceberg partitions table currently only reports data file sizes, not delete
            // file sizes.
            // This will be updated once Iceberg supports reporting delete file sizes.
            // See: https://github.com/apache/iceberg/issues/14803
            partitionInfo.setFileSize(totalDataFileSize != null ? totalDataFileSize : 0L);
            // last_updated_at from Iceberg PARTITIONS metadata table is in microseconds,
            // convert to milliseconds for consistency with snapshot.timestampMillis()
            partitionInfo.setLastCommitTime(lastUpdatedAt != null ? lastUpdatedAt / 1000 : 0L);

            partitions.add(partitionInfo);
          }
        }
      }
    } catch (Exception e) {
      LOG.warn(
          "Failed to use PARTITIONS metadata table, falling back to file scanning. Error: {}",
          e.getMessage());
      // Fallback to the old approach if metadata table access fails
      return collectPartitionsFromFileScan(table);
    }

    return partitions;
  }

  /**
   * Fallback method to collect partitions by scanning all files. This is kept for backward
   * compatibility and error cases.
   *
   * @param table The Iceberg table to scan
   * @return List of partition information
   */
  protected List<PartitionBaseInfo> collectPartitionsFromFileScan(Table table) {
    Map<Pair<Integer, String>, PartitionBaseInfo> partitionMap = new HashMap<>();
    Map<Integer, PartitionSpec> specs = table.specs();

    IcebergFindFiles manifestReader =
        new IcebergFindFiles(table).ignoreDeleted().planWith(executorService);

    try (CloseableIterable<IcebergFindFiles.IcebergManifestEntry> entries =
        manifestReader.entries()) {

      for (IcebergFindFiles.IcebergManifestEntry entry : entries) {
        ContentFile<?> file = entry.getFile();
        PartitionSpec spec = specs.get(file.specId());
        if (spec.isUnpartitioned()) {
          continue;
        }
        String partitionPath = spec.partitionToPath(file.partition());
        PartitionBaseInfo partitionInfo =
            partitionMap.computeIfAbsent(
                Pair.of(file.specId(), partitionPath),
                key -> new PartitionBaseInfo(key.getRight(), key.getLeft(), 0, 0L, 0L));
        partitionInfo.setFileCount(partitionInfo.getFileCount() + 1);
        partitionInfo.setFileSize(partitionInfo.getFileSize() + file.fileSizeInBytes());

        long snapshotId = entry.getSnapshotId();
        if (table.snapshot(snapshotId) != null) {
          long commitTime = table.snapshot(snapshotId).timestampMillis();
          partitionInfo.setLastCommitTime(Math.max(partitionInfo.getLastCommitTime(), commitTime));
        }
      }
    } catch (IOException e) {
      LOG.error("Failed to scan files for partition information", e);
    }

    return new ArrayList<>(partitionMap.values());
  }

  @Override
  public List<PartitionFileBaseInfo> getTableFiles(
      FusionTable fusionTable, String partition, Integer specId) {
    CloseableIterable<PartitionFileBaseInfo> tableFilesIterable =
        getTableFilesInternal(fusionTable, partition, specId);
    try {
      List<PartitionFileBaseInfo> result = new ArrayList<>();
      Iterables.addAll(result, tableFilesIterable);
      return result;
    } finally {
      try {
        tableFilesIterable.close();
      } catch (IOException e) {
        LOG.warn("Failed to close the manifest reader.", e);
      }
    }
  }

  @Override
  public List<TagOrBranchInfo> getTableTags(FusionTable fusionTable) {
    return getTableTagsOrBranches(fusionTable, SnapshotRef::isTag);
  }

  @Override
  public List<TagOrBranchInfo> getTableBranches(FusionTable fusionTable) {
    return getTableTagsOrBranches(fusionTable, SnapshotRef::isBranch);
  }

  @Override
  public List<ConsumerInfo> getTableConsumerInfos(FusionTable fusionTable) {
    return Collections.emptyList();
  }

  @Override
  public Pair<List<OptimizingProcessInfo>, Integer> getOptimizingProcessesInfo(
      FusionTable fusionTable,
      String type,
      ProcessStatus status,
      Long startedAfter,
      Long processId,
      int limit,
      int offset) {
    TableIdentifier tableIdentifier = fusionTable.id();
    ServerTableIdentifier identifier =
        getAs(
            TableMetaMapper.class,
            m ->
                m.selectTableIdentifier(
                    tableIdentifier.getCatalog(),
                    tableIdentifier.getDatabase(),
                    tableIdentifier.getTableName()));
    if (identifier == null) {
      return Pair.of(Collections.emptyList(), 0);
    }
    int total = 0;
    // page helper is 1-based
    int pageNumber = (offset / limit) + 1;
    // type may be a comma-separated list, e.g. MINOR,MAJOR,FULL
    List<String> types =
        type == null
            ? null
            : Arrays.stream(type.split(","))
                .map(String::trim)
                .filter(t -> !t.isEmpty())
                .collect(Collectors.toList());
    List<String> processTypes = types == null || types.isEmpty() ? null : types;
    List<TableProcessMeta> processMetaList = Collections.emptyList();
    try (Page<?> ignored = PageHelper.startPage(pageNumber, limit, true)) {
      processMetaList =
          getAs(
              TableProcessMapper.class,
              mapper ->
                  mapper.listProcessMetaWithSnapshotExpiry(
                      identifier.getId(), processTypes, status, startedAfter, processId));
      PageInfo<TableProcessMeta> pageInfo = new PageInfo<>(processMetaList);
      total = (int) pageInfo.getTotal();
      LOG.info(
          "Get optimizing processes total : {} , pageNumber:{}, limit:{}, offset:{}",
          total,
          pageNumber,
          limit,
          offset);
      if (pageInfo.getSize() == 0) {
        return Pair.of(Collections.emptyList(), 0);
      }
    }
    List<Long> processIds =
        processMetaList.stream().map(TableProcessMeta::getProcessId).collect(Collectors.toList());
    Map<Long, List<OptimizingTaskMeta>> optimizingTasks =
        getAs(OptimizingProcessMapper.class, mapper -> mapper.selectOptimizeTaskMetas(processIds))
            .stream()
            .collect(Collectors.groupingBy(OptimizingTaskMeta::getProcessId));

    LOG.info("Get {} optimizing tasks. ", optimizingTasks.size());
    return Pair.of(
        processMetaList.stream()
            .map(
                p ->
                    buildOptimizingProcessInfo(
                        identifier, p, optimizingTasks.get(p.getProcessId())))
            .collect(Collectors.toList()),
        total);
  }

  @Override
  public Map<String, String> getTableOptimizingTypes(FusionTable fusionTable) {
    Map<String, String> types = Maps.newHashMap();
    for (OptimizingType type : OptimizingType.values()) {
      types.put(type.name(), OptimizingStatus.ofOptimizingType(type).displayValue());
    }
    return types;
  }

  @Override
  public List<OptimizingTaskInfo> getOptimizingTaskInfos(
      FusionTable fusionTable, String processId) {
    long id = Long.parseLong(processId);
    List<OptimizingTaskMeta> optimizingTaskMetaList =
        getAs(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMetas(Collections.singletonList(id)));
    if (CollectionUtils.isEmpty(optimizingTaskMetaList)) {
      return Collections.emptyList();
    }
    return optimizingTaskMetaList.stream()
        .map(
            taskMeta ->
                new OptimizingTaskInfo(
                    taskMeta.getTableId(),
                    String.valueOf(taskMeta.getProcessId()),
                    taskMeta.getTaskId(),
                    taskMeta.getPartitionData(),
                    ProcessTaskStatus.valueOf(taskMeta.getStatus().name()),
                    taskMeta.getRetryNum(),
                    taskMeta.getOptimizerToken(),
                    taskMeta.getThreadId(),
                    taskMeta.getStartTime(),
                    taskMeta.getEndTime(),
                    taskMeta.getCostTime(),
                    taskMeta.getFailReason(),
                    taskMeta.getMetricsSummary().getInputFilesStatistics(),
                    taskMeta.getMetricsSummary().getOutputFilesStatistics(),
                    taskMeta.getMetricsSummary().summaryAsMap(true),
                    taskMeta.getProperties()))
        .collect(Collectors.toList());
  }

  private CloseableIterable<PartitionFileBaseInfo> getTableFilesInternal(
      FusionTable fusionTable, String partition, Integer specId) {
    return collectFileInfo(fusionTable.table(), partition, specId);
  }

  private CloseableIterable<PartitionFileBaseInfo> collectFileInfo(
      Table table, String partition, Integer specId) {
    Map<Integer, PartitionSpec> specs = table.specs();

    IcebergFindFiles manifestReader =
        new IcebergFindFiles(table).ignoreDeleted().planWith(executorService);

    if (partition != null
        && !partition.isBlank()
        && !"null".equals(partition)
        && specId != null
        && hasPartitionedSpec(specs)) {
      PartitionSpec spec = specs.get(specId);
      Preconditions.checkArgument(
          spec != null && spec.isPartitioned(), "Invalid partition spec ID: %s", specId);
      GenericRecord partitionData = PartitionDataFiles.data(spec, partition);
      manifestReader.inPartitions(spec, partitionData);
    }

    CloseableIterable<IcebergFindFiles.IcebergManifestEntry> entries = manifestReader.entries();

    return CloseableIterable.transform(
        entries,
        entry -> {
          ContentFile<?> contentFile = entry.getFile();
          long snapshotId = entry.getSnapshotId();

          PartitionSpec partitionSpec = specs.get(contentFile.specId());
          String partitionPath = partitionSpec.partitionToPath(contentFile.partition());
          long fileSize = contentFile.fileSizeInBytes();
          DataFileType dataFileType = DataFileType.ofContentId(contentFile.content().id());
          long commitTime = -1;
          if (table.snapshot(snapshotId) != null) {
            commitTime = table.snapshot(snapshotId).timestampMillis();
          }
          PartitionFileBaseInfo info =
              new PartitionFileBaseInfo(
                  String.valueOf(snapshotId),
                  dataFileType.name(),
                  commitTime,
                  partitionPath,
                  contentFile.specId(),
                  contentFile.path().toString(),
                  fileSize);
          info.setRecords(contentFile.recordCount());
          return info;
        });
  }

  private TableBasicInfo getTableBasicInfo(FusionTable table) {
    try {
      TableBasicInfo tableBasicInfo = new TableBasicInfo();
      tableBasicInfo.setTableIdentifier(table.id());
      TableStatistics changeInfo = null;
      TableStatistics baseInfo = new TableStatistics();
      TableStatCollector.fillTableStatistics(baseInfo, table.table(), table.id());

      tableBasicInfo.setChangeStatistics(changeInfo);
      tableBasicInfo.setBaseStatistics(baseInfo);
      tableBasicInfo.setTableStatistics(TableStatCollector.union(changeInfo, baseInfo));

      long createTime =
          PropertyUtil.propertyAsLong(
              table.properties(),
              TableProperties.TABLE_CREATE_TIME,
              TableProperties.TABLE_CREATE_TIME_DEFAULT);
      if (createTime != TableProperties.TABLE_CREATE_TIME_DEFAULT) {
        if (tableBasicInfo.getTableStatistics() != null) {
          if (tableBasicInfo.getTableStatistics().getSummary() == null) {
            tableBasicInfo.getTableStatistics().setSummary(new HashMap<>());
          } else {
            LOG.warn("{} summary is null", table.id());
          }
          tableBasicInfo
              .getTableStatistics()
              .getSummary()
              .put("createTime", String.valueOf(createTime));
        } else {
          LOG.warn("{} table statistics is null {}", table.id(), tableBasicInfo);
        }
      }
      return tableBasicInfo;
    } catch (Throwable t) {
      LOG.error("{} failed to build table basic info", table.id(), t);
      throw t;
    }
  }

  private ServerTableMeta getServerTableMeta(FusionTable fusionTable) {
    Table table = fusionTable.table();
    ServerTableMeta serverTableMeta = new ServerTableMeta();
    serverTableMeta.setTableType(fusionTable.format().toString());
    serverTableMeta.setTableIdentifier(fusionTable.id());
    serverTableMeta.setBaseLocation(table.location());
    Map<String, String> tableProperties = Maps.newHashMap(fusionTable.properties());
    fillTableProperties(serverTableMeta, tableProperties);
    if (tableProperties.containsKey(TableProperties.COMMENT)) {
      String comment = tableProperties.get(TableProperties.COMMENT);
      serverTableMeta.setComment(comment);
    }

    serverTableMeta.setPartitionColumnList(
        table.spec().fields().stream()
            .map(item -> buildPartitionFieldFromPartitionSpec(table.spec().schema(), item))
            .collect(Collectors.toList()));
    serverTableMeta.setSchema(
        table.schema().columns().stream()
            .map(IcebergTableDescriptor::buildColumnInfoFromNestedField)
            .collect(Collectors.toList()));

    serverTableMeta.setFilter(null);
    serverTableMeta.setPkList(
        serverTableMeta.getSchema().stream()
            .filter(s -> table.schema().identifierFieldNames().contains(s.getField()))
            .collect(Collectors.toList()));
    return serverTableMeta;
  }

  private void fillTableProperties(
      ServerTableMeta serverTableMeta, Map<String, String> properties) {
    serverTableMeta.setTableWatermark(properties.remove(TableProperties.WATERMARK_TABLE));
    serverTableMeta.setBaseWatermark(properties.remove(TableProperties.WATERMARK_BASE_STORE));
    serverTableMeta.setCreateTime(
        PropertyUtil.propertyAsLong(
            properties,
            TableProperties.TABLE_CREATE_TIME,
            TableProperties.TABLE_CREATE_TIME_DEFAULT));
    properties.remove(TableProperties.TABLE_CREATE_TIME);

    TableProperties.READ_PROTECTED_PROPERTIES.forEach(properties::remove);
    serverTableMeta.setProperties(properties);
  }

  private List<TagOrBranchInfo> getTableTagsOrBranches(
      FusionTable fusionTable, Predicate<SnapshotRef> predicate) {
    List<TagOrBranchInfo> result = new ArrayList<>();
    Map<String, SnapshotRef> snapshotRefs = fusionTable.table().refs();
    snapshotRefs.forEach(
        (name, snapshotRef) -> {
          if (predicate.test(snapshotRef)) {
            result.add(buildTagOrBranchInfo(name, snapshotRef));
          }
        });
    result.sort(Comparator.comparing(TagOrBranchInfo::getName));
    return result;
  }

  private static AMSColumnInfo buildColumnInfoFromNestedField(Types.NestedField field) {
    if (field == null) {
      return null;
    }
    return new AMSColumnInfo.Builder()
        .fieldId(field.fieldId())
        .field(field.name())
        .type(field.type().toString())
        .required(field.isRequired())
        .comment(field.doc())
        .build();
  }

  private static AMSPartitionField buildPartitionFieldFromPartitionSpec(
      Schema schema, PartitionField pf) {
    return new AMSPartitionField.Builder()
        .field(pf.name())
        .sourceField(schema.findColumnName(pf.sourceId()))
        .transform(pf.transform().toString())
        .fieldId(pf.fieldId())
        .sourceFieldId(pf.sourceId())
        .build();
  }

  private static TagOrBranchInfo buildTagOrBranchInfo(String name, SnapshotRef snapshotRef) {
    String type = null;
    if (snapshotRef.isTag()) {
      type = TagOrBranchInfo.TAG;
    } else if (snapshotRef.isBranch()) {
      type = TagOrBranchInfo.BRANCH;
    } else {
      throw new RuntimeException("Invalid snapshot ref: " + snapshotRef);
    }
    return new TagOrBranchInfo(
        name,
        snapshotRef.snapshotId(),
        snapshotRef.minSnapshotsToKeep(),
        snapshotRef.maxSnapshotAgeMs(),
        snapshotRef.maxRefAgeMs(),
        type);
  }

  private static OptimizingProcessInfo buildOptimizingProcessInfo(
      ServerTableIdentifier identifier,
      TableProcessMeta meta,
      List<OptimizingTaskMeta> optimizingTaskStats) {
    if (meta == null) {
      return null;
    }
    OptimizingProcessInfo result = new OptimizingProcessInfo();

    if (optimizingTaskStats != null) {
      int successTasks = 0;
      int runningTasks = 0;
      for (OptimizingTaskMeta optimizingTaskStat : optimizingTaskStats) {
        TaskRuntime.Status status = optimizingTaskStat.getStatus();
        switch (status) {
          case SUCCESS:
            successTasks++;
            break;
          case SCHEDULED:
          case ACKED:
            runningTasks++;
            break;
        }
      }
      result.setTotalTasks(optimizingTaskStats.size());
      result.setSuccessTasks(successTasks);
      result.setRunningTasks(runningTasks);
    }
    // A snapshot expiry run has no summary until it succeeds.
    MetricsSummary summary =
        MetricsSummary.fromMap(
            meta.getSummary() == null ? Collections.emptyMap() : meta.getSummary());
    result.setInputFiles(summary.getInputFilesStatistics());
    result.setOutputFiles(summary.getOutputFilesStatistics());
    result.setTableId(meta.getTableId());
    result.setCatalogName(identifier.getCatalog());
    result.setDbName(identifier.getDatabase());
    result.setTableName(identifier.getTableName());

    result.setProcessId(String.valueOf(meta.getProcessId()));
    result.setStartTime(meta.getCreateTime());
    result.setOptimizingType(meta.getProcessType());
    result.setStatus(ProcessStatus.valueOf(meta.getStatus().name()));
    result.setFailReason(meta.getFailMessage());
    result.setDuration(
        meta.getFinishTime() > 0
            ? meta.getFinishTime() - meta.getCreateTime()
            : System.currentTimeMillis() - meta.getCreateTime());
    result.setFinishTime(meta.getFinishTime());
    // health before and after are returned as their own fields, not as summary keys
    result.setSummary(RunHealthSummary.withoutHealthKeys(meta.getSummary()));
    result.setBefore(RunHealthSummary.before(meta.getSummary()));
    result.setAfter(RunHealthSummary.after(meta.getSummary()));
    result.setCommittedSnapshotId(RunHealthSummary.committedSnapshot(meta.getSummary()));
    return result;
  }
}

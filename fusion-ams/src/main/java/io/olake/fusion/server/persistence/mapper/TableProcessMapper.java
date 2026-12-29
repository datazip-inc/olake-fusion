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

package io.olake.fusion.server.persistence.mapper;

import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.persistence.converter.Long2TsConverter;
import io.olake.fusion.server.persistence.converter.Map2StringConverter;
import io.olake.fusion.server.persistence.extension.InListExtendedLanguageDriver;
import io.olake.fusion.server.process.TableProcessMeta;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Lang;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.ResultMap;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.Collection;
import java.util.List;
import java.util.Map;

public interface TableProcessMapper {
  /** Compaction runs of one table in one status, with the columns of {@code tableProcessMap}. */
  String TABLE_RUNS =
      "SELECT process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, finish_time, fail_message, process_parameters, summary "
          + "FROM table_process WHERE table_id = #{tableId} AND status = #{status} ";

  /** The newest of the table's runs past its newest {@code keep}; null when it has no more. */
  @Select(
      "SELECT process_id FROM table_process WHERE table_id = #{tableId}"
          + " ORDER BY process_id DESC LIMIT 1 OFFSET #{keep}")
  Long selectNewestOverLimit(@Param("tableId") long tableId, @Param("keep") int keep);

  @Delete("DELETE FROM table_process WHERE process_id <= #{processId} AND table_id = #{tableId}")
  void deleteBefore(@Param("tableId") long tableId, @Param("processId") long processId);

  @Insert(
      "INSERT INTO table_process "
          + "(process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, process_parameters, summary) "
          + "VALUES (#{processId}, #{tableId}, #{externalProcessIdentifier}, #{status}, #{processType}, #{processStage}, "
          + "#{executionEngine}, #{retryNumber}, "
          + "#{createTime, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}, "
          + "#{processParameters, typeHandler=io.olake.fusion.server.persistence.converter.Map2StringConverter}, "
          + "#{summary, typeHandler=io.olake.fusion.server.persistence.converter.Map2StringConverter})")
  void insertProcess(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("externalProcessIdentifier") String externalProcessIdentifier,
      @Param("status") ProcessStatus status,
      @Param("processType") String processType,
      @Param("processStage") String processStage,
      @Param("executionEngine") String executionEngine,
      @Param("retryNumber") int retryNumber,
      @Param("createTime") long createTime,
      @Param("processParameters") Map<String, String> processParameters,
      @Param("summary") Map<String, String> summary);

  @Update(
      "UPDATE table_process SET external_process_identifier = #{externalProcessIdentifier},"
          + "status = #{status}, "
          + "process_stage = #{processStage}, "
          + "retry_number = #{retryNumber}, "
          + "finish_time = #{finishTime, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}, "
          + "fail_message = #{failMessage, jdbcType=VARCHAR}, "
          + "process_parameters = #{processParameters, typeHandler=io.olake.fusion.server.persistence.converter.Map2StringConverter}, "
          + "summary = #{summary, typeHandler=io.olake.fusion.server.persistence.converter.Map2StringConverter} "
          + "WHERE process_id = #{processId} AND table_id = #{tableId}")
  void updateProcess(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("externalProcessIdentifier") String externalProcessIdentifier,
      @Param("status") ProcessStatus status,
      @Param("processStage") String processStage,
      @Param("retryNumber") int retryNumber,
      @Param("finishTime") long finishTime,
      @Param("failMessage") String failMessage,
      @Param("processParameters") Map<String, String> processParameters,
      @Param("summary") Map<String, String> summary);

  @Update(
      "UPDATE table_process SET process_type = #{processType} WHERE process_id = #{processId} AND table_id = #{tableId}")
  void updateProcessType(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("processType") String processType);

  @Select(
      "SELECT process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, finish_time, fail_message, process_parameters, summary "
          + "FROM table_process WHERE process_id = #{processId}")
  @Results(
      id = "tableProcessMap",
      value = {
        @Result(column = "process_id", property = "processId"),
        @Result(column = "table_id", property = "tableId"),
        @Result(column = "external_process_identifier", property = "externalProcessIdentifier"),
        @Result(column = "status", property = "status"),
        @Result(column = "process_type", property = "processType"),
        @Result(column = "process_stage", property = "processStage"),
        @Result(column = "execution_engine", property = "executionEngine"),
        @Result(column = "retry_number", property = "retryNumber"),
        @Result(
            column = "create_time",
            property = "createTime",
            typeHandler = Long2TsConverter.class),
        @Result(
            column = "finish_time",
            property = "finishTime",
            typeHandler = Long2TsConverter.class),
        @Result(column = "fail_message", property = "failMessage"),
        @Result(
            column = "process_parameters",
            property = "processParameters",
            typeHandler = Map2StringConverter.class),
        @Result(column = "summary", property = "summary", typeHandler = Map2StringConverter.class)
      })
  TableProcessMeta getProcessMeta(@Param("processId") long processId);

  /**
   * The table's compaction runs together with its snapshot expiry runs, newest first. Expiry runs
   * come from {@code snapshot_expiry_process} with process type {@value
   * SnapshotExpiryProcessMapper#PROCESS_TYPE}; a {@code processType} filter selects one of the two.
   */
  @Select(
      "<script>"
          + "SELECT process_id, table_id, status, process_type, create_time, finish_time,"
          + " fail_message, summary FROM ("
          + "SELECT process_id, table_id, status, process_type, create_time, finish_time,"
          + " fail_message, summary FROM table_process"
          + " UNION ALL "
          + "SELECT process_id, table_id, status, '"
          + SnapshotExpiryProcessMapper.PROCESS_TYPE
          + "' AS process_type, create_time, finish_time, fail_message, summary"
          + " FROM snapshot_expiry_process"
          + ") processes WHERE table_id = #{tableId}"
          + "<if test='processTypes != null'> AND process_type IN"
          + "<foreach collection='processTypes' item='type' open='(' separator=',' close=')'>"
          + "#{type}</foreach></if>"
          + "<if test='status != null'> AND status = #{status}</if>"
          + "<if test='startedAfter != null'> AND create_time &gt;= "
          + "#{startedAfter, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}</if>"
          + "<if test='processId != null'> AND process_id = #{processId}</if>"
          + " ORDER BY process_id DESC"
          + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> listProcessMetaWithSnapshotExpiry(
      @Param("tableId") long tableId,
      @Param("processTypes") Collection<String> processTypes,
      @Param("status") ProcessStatus status,
      @Param("startedAfter") Long startedAfter,
      @Param("processId") Long processId);

  /**
   * The process type of one compaction or snapshot expiry run, or null when neither has this id. An
   * expiry run has process type {@value SnapshotExpiryProcessMapper#PROCESS_TYPE}. If both have the
   * id, the compaction run wins.
   */
  @Select(
      "SELECT process_type FROM ("
          + "SELECT process_type, 0 AS priority FROM table_process WHERE process_id = #{processId}"
          + " UNION ALL "
          + "SELECT '"
          + SnapshotExpiryProcessMapper.PROCESS_TYPE
          + "' AS process_type, 1 AS priority"
          + " FROM snapshot_expiry_process WHERE process_id = #{processId}"
          + ") processes ORDER BY priority LIMIT 1")
  String getProcessTypeWithSnapshotExpiry(@Param("processId") long processId);

  @Select(
      "SELECT max(process_id) FROM table_process "
          + "WHERE table_id in (#{tables::number[]}) "
          + "GROUP BY table_id ")
  @Lang(InListExtendedLanguageDriver.class)
  List<Long> selectTableMaxProcessIds(@Param("tables") Collection<Long> tables);

  /**
   * The latest run per table and process type, whatever its status, compaction and snapshot expiry
   * runs together (expiry runs have process type {@value
   * SnapshotExpiryProcessMapper#PROCESS_TYPE}).
   */
  @Select(
      "<script>"
          + "SELECT DISTINCT ON (table_id, process_type) process_id, table_id, status, process_type,"
          + " finish_time FROM ("
          + "SELECT process_id, table_id, status, process_type, finish_time FROM table_process"
          + " UNION ALL "
          + "SELECT process_id, table_id, status, '"
          + SnapshotExpiryProcessMapper.PROCESS_TYPE
          + "' AS process_type, finish_time FROM snapshot_expiry_process"
          + ") processes WHERE table_id IN"
          + "<foreach collection='tableIds' item='id' open='(' separator=',' close=')'>"
          + "#{id}</foreach>"
          + " ORDER BY table_id, process_type, process_id DESC"
          + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> selectLastProcesses(@Param("tableIds") Collection<Long> tableIds);

  /** The table's latest compaction runs in {@code status}, newest first. */
  @Select(TABLE_RUNS + "ORDER BY process_id DESC LIMIT #{limit}")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> selectLatestProcesses(
      @Param("tableId") long tableId,
      @Param("status") ProcessStatus status,
      @Param("limit") int limit);

  @Update(
      "UPDATE table_process SET summary = #{summary, typeHandler=io.olake.fusion.server.persistence.converter.Map2StringConverter} "
          + "WHERE process_id = #{processId}")
  void updateProcessSummary(
      @Param("processId") long processId, @Param("summary") Map<String, String> summary);

  /**
   * The table's compaction runs in {@code status} started at or after {@code from}, oldest first.
   */
  @Select(
      TABLE_RUNS
          + "AND create_time >= #{from, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter} "
          + "ORDER BY process_id")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> selectProcessesSince(
      @Param("tableId") long tableId,
      @Param("status") ProcessStatus status,
      @Param("from") long from);

  /**
   * The number of the table's compaction runs in {@code status} started at or after {@code from}.
   */
  @Select(
      "SELECT COUNT(*) FROM table_process WHERE table_id = #{tableId} AND status = #{status} "
          + "AND create_time >= #{from, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}")
  int countProcessesSince(
      @Param("tableId") long tableId,
      @Param("status") ProcessStatus status,
      @Param("from") long from);
}

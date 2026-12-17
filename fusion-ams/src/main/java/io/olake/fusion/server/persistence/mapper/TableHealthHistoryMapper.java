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

import io.olake.fusion.server.persistence.HealthHistoryRow;
import io.olake.fusion.server.persistence.converter.Long2TsConverter;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/** {@code table_health_history}: the health of each checked snapshot. */
public interface TableHealthHistoryMapper {

  /** Adds the snapshot's row, or replaces it when the snapshot is checked again. */
  @Insert(
      "INSERT INTO table_health_history (table_id, snapshot_id, commit_time, checked_at, operation,"
          + " producer, score, checks) VALUES ("
          + "#{row.tableId}, #{row.snapshotId}, "
          + "#{row.commitTime, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}, "
          + "#{row.checkedAt, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}, "
          + "#{row.operation}, #{row.producer}, #{row.score}, #{row.checks})"
          + " ON CONFLICT (table_id, snapshot_id) DO UPDATE SET checked_at = EXCLUDED.checked_at,"
          + " score = EXCLUDED.score, checks = EXCLUDED.checks")
  void upsert(@Param("row") HealthHistoryRow row);

  /** The snapshot of the table's last stored check, or null. */
  @Select(
      "SELECT snapshot_id FROM table_health_history WHERE table_id = #{tableId}"
          + " ORDER BY checked_at DESC LIMIT 1")
  Long selectLastCheckedSnapshot(@Param("tableId") long tableId);

  /** The table's rows committed at or after {@code from}, oldest first. */
  @Select(
      "SELECT table_id, snapshot_id, commit_time, checked_at, operation, producer, score, checks"
          + " FROM table_health_history"
          + " WHERE table_id = #{tableId} AND commit_time >= "
          + "#{from, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter} "
          + "ORDER BY commit_time, snapshot_id")
  @Results(
      id = "healthHistoryMap",
      value = {
        @Result(column = "table_id", property = "tableId"),
        @Result(column = "snapshot_id", property = "snapshotId"),
        @Result(
            column = "commit_time",
            property = "commitTime",
            typeHandler = Long2TsConverter.class),
        @Result(
            column = "checked_at",
            property = "checkedAt",
            typeHandler = Long2TsConverter.class),
        @Result(column = "operation", property = "operation"),
        @Result(column = "producer", property = "producer"),
        @Result(column = "score", property = "score"),
        @Result(column = "checks", property = "checks")
      })
  List<HealthHistoryRow> selectSince(@Param("tableId") long tableId, @Param("from") long from);

  /** The tables with more than {@code maxRows} rows. */
  @Select(
      "SELECT table_id FROM table_health_history GROUP BY table_id HAVING count(*) > #{maxRows}")
  List<Long> selectTablesOverLimit(@Param("maxRows") int maxRows);

  /** Deletes the table's rows past its newest {@code maxRows}, by commit time. */
  @Delete(
      "DELETE FROM table_health_history h USING (SELECT snapshot_id, row_number()"
          + " OVER (ORDER BY commit_time DESC, snapshot_id DESC) AS nth"
          + " FROM table_health_history WHERE table_id = #{tableId}) r"
          + " WHERE h.table_id = #{tableId} AND h.snapshot_id = r.snapshot_id AND r.nth > #{maxRows}")
  int deleteOverLimit(@Param("tableId") long tableId, @Param("maxRows") int maxRows);

  /** Deletes every row last checked before {@code before}, for all tables. */
  @Delete(
      "DELETE FROM table_health_history WHERE checked_at < #{before, typeHandler=io.olake.fusion.server.persistence.converter.Long2TsConverter}")
  int deleteCheckedBefore(@Param("before") long before);
}

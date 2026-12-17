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

import io.olake.fusion.server.persistence.HealthPartitionRow;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;

import java.util.Collection;
import java.util.List;

/** {@code table_health_partition}: data files per partition of each table. */
public interface TableHealthPartitionMapper {

  /** The rows of these partitions that exist. */
  @Select(
      "<script>SELECT partition_key, data_files, small_files, medium_files"
          + " FROM table_health_partition WHERE table_id = #{tableId} AND partition_key IN"
          + " <foreach collection='keys' item='key' open='(' separator=',' close=')'>#{key}</foreach>"
          + "</script>")
  @Results({
    @Result(column = "partition_key", property = "partitionKey"),
    @Result(column = "data_files", property = "dataFiles"),
    @Result(column = "small_files", property = "smallFiles"),
    @Result(column = "medium_files", property = "mediumFiles")
  })
  List<HealthPartitionRow> selectRows(
      @Param("tableId") long tableId, @Param("keys") Collection<String> keys);

  @Insert(
      "<script>INSERT INTO table_health_partition"
          + " (table_id, partition_key, data_files, small_files, medium_files) VALUES"
          + " <foreach collection='rows' item='r' separator=','>"
          + "(#{tableId}, #{r.partitionKey}, #{r.dataFiles}, #{r.smallFiles}, #{r.mediumFiles})"
          + "</foreach>"
          + " ON CONFLICT (table_id, partition_key) DO UPDATE SET data_files = EXCLUDED.data_files,"
          + " small_files = EXCLUDED.small_files, medium_files = EXCLUDED.medium_files</script>")
  void upsertRows(@Param("tableId") long tableId, @Param("rows") List<HealthPartitionRow> rows);

  @Delete(
      "<script>DELETE FROM table_health_partition WHERE table_id = #{tableId} AND partition_key IN"
          + " <foreach collection='keys' item='key' open='(' separator=',' close=')'>#{key}</foreach>"
          + "</script>")
  void deleteRows(@Param("tableId") long tableId, @Param("keys") Collection<String> keys);

  @Delete("DELETE FROM table_health_partition WHERE table_id = #{tableId}")
  void deleteAllRows(@Param("tableId") long tableId);
}

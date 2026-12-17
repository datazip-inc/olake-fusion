-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.
--
-- Modified by Datazip Inc. in 2026

-- One row per checked snapshot of a table: its health score and every check value, with what
-- the snapshot changed. A snapshot checked again (daily, or on refresh) keeps one row. The health
-- job deletes rows last checked over 7 days ago and a table's rows past its newest 10,080.
CREATE TABLE IF NOT EXISTS table_health_history
(
    table_id      BIGINT NOT NULL,
    snapshot_id   BIGINT NOT NULL,
    commit_time   TIMESTAMPTZ NOT NULL,
    checked_at    TIMESTAMPTZ NOT NULL,
    operation     VARCHAR(32),
    producer      VARCHAR(32),
    score         INT NOT NULL,
    checks        TEXT NOT NULL,
    PRIMARY KEY (table_id, snapshot_id)
);
CREATE INDEX IF NOT EXISTS table_health_history_time_index
    ON table_health_history (table_id, commit_time);
CREATE INDEX IF NOT EXISTS table_health_history_checked_index
    ON table_health_history (checked_at);
COMMENT ON TABLE table_health_history IS 'Health of each checked snapshot, kept 7 days, at most 10,080 per table';
COMMENT ON COLUMN table_health_history.table_id IS 'Table identifier id';
COMMENT ON COLUMN table_health_history.snapshot_id IS 'The checked snapshot';
COMMENT ON COLUMN table_health_history.commit_time IS 'When the snapshot was committed';
COMMENT ON COLUMN table_health_history.checked_at IS 'When the snapshot was last checked';
COMMENT ON COLUMN table_health_history.operation IS 'Iceberg operation, e.g. append or replace';
COMMENT ON COLUMN table_health_history.producer IS 'snapshot.producer: INGESTION or OPTIMIZE';
COMMENT ON COLUMN table_health_history.score IS 'Health score, 0-100';
COMMENT ON COLUMN table_health_history.checks IS 'Value of each check, JSON';

-- Data files per partition of each table, for the small and medium file checks: a partition with
-- one data file has nothing to merge it with. Each health check updates the partitions its new
-- snapshots touched; a full scan rewrites the table's rows.
CREATE TABLE IF NOT EXISTS table_health_partition
(
    table_id      BIGINT NOT NULL,
    partition_key TEXT NOT NULL,
    data_files    INT NOT NULL,
    small_files   INT NOT NULL,
    medium_files  INT NOT NULL,
    PRIMARY KEY (table_id, partition_key)
);
COMMENT ON TABLE table_health_partition IS 'Data files per partition, for the small and medium file checks';
COMMENT ON COLUMN table_health_partition.table_id IS 'Table identifier id';
COMMENT ON COLUMN table_health_partition.partition_key IS 'Partition spec id and partition path, e.g. 1/day=2026-12-17';
COMMENT ON COLUMN table_health_partition.data_files IS 'Data files in the partition';
COMMENT ON COLUMN table_health_partition.small_files IS 'Of those, small files';
COMMENT ON COLUMN table_health_partition.medium_files IS 'Of those, medium files';

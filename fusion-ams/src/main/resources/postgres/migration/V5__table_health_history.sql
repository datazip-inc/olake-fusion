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
    operation     TEXT,
    producer      TEXT,
    score         INT NOT NULL,
    checks        TEXT NOT NULL,
    PRIMARY KEY (table_id, snapshot_id)
);
CREATE INDEX IF NOT EXISTS table_health_history_time_index
    ON table_health_history (table_id, commit_time);
CREATE INDEX IF NOT EXISTS table_health_history_checked_index
    ON table_health_history (checked_at);
COMMENT ON TABLE table_health_history IS 'Health of each checked snapshot, kept 7 days, at most 10,080 per table';
COMMENT ON COLUMN table_health_history.table_id IS 'The table: table_identifier.table_id. A dropped table''s rows stay until they are 7 days old';
COMMENT ON COLUMN table_health_history.snapshot_id IS 'The Iceberg snapshot this health was worked out at. One row per snapshot and table';
COMMENT ON COLUMN table_health_history.commit_time IS 'When the snapshot was committed, from the snapshot itself: the point''s time on the history graph. The API''s range (days) and the 10,080-row limit go by it';
COMMENT ON COLUMN table_health_history.checked_at IS 'When this snapshot was last checked. Updated, with score and checks, when the same snapshot is worked out again, e.g. by the daily full scan or a refresh; rows are deleted 7 days after it';
COMMENT ON COLUMN table_health_history.operation IS 'The snapshot''s Iceberg operation: append (files added), overwrite (files or deletes added and removed), delete (files or rows removed) or replace (files rewritten, same rows: a compaction)';
COMMENT ON COLUMN table_health_history.producer IS 'Who wrote the snapshot, from snapshot.producer in its summary: OPTIMIZE (a Fusion compaction), DATA_EXPIRATION or CLEAN_DANGLING_DELETE (Fusion maintenance), otherwise INGESTION, also when it is not set (OLake, Spark and other writers)';
COMMENT ON COLUMN table_health_history.score IS 'Health score at this snapshot, 0-100, higher is better: 100 / (1 + the latency the checks add to a query). 80 or more is Healthy (Warning if any check is Critical), 50-79 Warning, below 50 Critical';
COMMENT ON COLUMN table_health_history.checks IS 'JSON object, check to measured value. SMALL_FILES, MEDIUM_FILES: share of data files that are small (medium) and can be merged, 0-1. EQUALITY_DELETES, POSITION_DELETES: share of rows deleted by such delete files, 0-1. SNAPSHOT_BUILDUP: number of snapshots expiry would remove. Example: {"SMALL_FILES":0.25,"MEDIUM_FILES":0.0,"EQUALITY_DELETES":0.01,"POSITION_DELETES":0.0,"SNAPSHOT_BUILDUP":12.0}';

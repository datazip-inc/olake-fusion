<!--
  - Licensed to the Apache Software Foundation (ASF) under one
  - or more contributor license agreements.  See the NOTICE file
  - distributed with this work for additional information
  - regarding copyright ownership.  The ASF licenses this file
  - to you under the Apache License, Version 2.0 (the
  - "License"); you may not use this file except in compliance
  - with the License.  You may obtain a copy of the License at
  -
  -     http://www.apache.org/licenses/LICENSE-2.0
  -
  - Unless required by applicable law or agreed to in writing, software
  - distributed under the License is distributed on an "AS IS" BASIS,
  - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  - See the License for the specific language governing permissions and
  - limitations under the License.
  -
  - Modified by Datazip Inc. in 2026
  -->

# Query runtime benchmark: Fusion against Spark

The same CDC workload runs on two copies of TPC-H `lineitem`. The **Fusion arm** is compacted by
Fusion on its Lite, Medium and Full crons. The **Spark arm** is compacted by Spark's
`rewrite_data_files` on its own cron. TPC-H Q1 runs on both tables on a cron, and its runtime is
recorded next to the time each arm spent compacting.

It runs locally, on the integration tests' Docker stack with Kind. It is not part of CI.

## Run it

Needs Docker, JDK 17 and, for `prepare`, `make` and a C compiler.

1. Pin the TPC-H generator once: copy `scripts/tpch-dbgen.pin.example` to
   `scripts/tpch-dbgen.pin` and fill it in (or pass `--pin FILE`).
2. Prepare S0 and the CDC sets once. The defaults are SF 50 and 90 sets, which last 3 hours at
   one set every 2 minutes (`--sf N`, `--sets N` to change them).

   ```shell
   tools/fusion-perf/scripts/benchmark.sh prepare
   ```

   `--cdc-share S` (0 to 1, default `cdc.share` of `config/benchmark.properties`, 0.1109) scales
   each set's RF1 inserts and RF3 updates alike. 0.1109 gives about 50k updated and 33k inserted
   rows per set at SF 50 (about 0.0165 % of the table). At 1 a set updates about 0.15 % of the
   table; 0.075 gives about 0.011 %, the change rate of OLake's published compaction benchmark
   (about 200k of 1.8 billion rows every 2 minutes).

3. Run both arms at once, until the sets run out:

   ```shell
   tools/fusion-perf/scripts/benchmark.sh run --out ~/pf-bm
   ```

   With the defaults, Fusion runs Lite at :20 and :40 and Medium at :00, and Spark runs
   `rewrite_data_files` at :00, :20 and :40. At the end, `run` writes the graph, `report.html`
   (see "Graph" below), into the run's directory.

4. Remove the stack. S0 and the sets stay (MinIO and the REST catalog keep their volumes), so the
   next `run` starts again from S0 without `prepare`. `down --all` removes them too.

   ```shell
   tools/fusion-perf/scripts/benchmark.sh down
   ```

`run` options:

| Option | Default | Meaning |
| --- | --- | --- |
| `--out DIR` | required | Results go to `DIR/result/pf-bm/<YYYY-MM-DD>-<n>/` |
| `--arm FUSION` or `--arm SPARK` | both | Run one arm only |
| `--minor-cron`, `--major-cron`, `--full-cron` | `20,40 * * * *`, `0 * * * *`, never | Fusion's Lite, Medium and Full crons |
| `--spark-cron` | `0,20,40 * * * *` | The Spark arm's `rewrite_data_files` cron |
| `--parallelism P` | 3 | Fusion's optimizer threads (`-p`) and, on both arms, `spark.dynamicAllocation.maxExecutors` |
| `--executor-memory M` | 8g | Both arms' `spark.executor.memory` |
| `--set key=value` | | Any other key of `config/benchmark.properties` |

All crons are 5-field Unix crons in UTC. The query engines' heap and container limit come from
`BM_QUERY_MEMORY` (default 16g) and `BM_QUERY_MEM_LIMIT` (default 24g) in the environment.

## What a run does

- Each arm's table is registered from S0, so both start from the same clean snapshot.
- **Ingestion**, `ingestion.cron` (every 2 minutes): both arms apply the next set at the same tick.
  The set number is read from the table's latest ingestion snapshot summary (`pf-bm.set`). One set
  is one row delta: RF1 inserts as plain data files, and RF3 updates as one equality delete file on
  `(l_orderkey, l_linenumber)` plus one data file with the new rows. The run stops when no set is
  left.
- **Query**, `query.cron` (every 3 minutes, on odd minutes so never at an ingestion's tick): TPC-H Q1 on both arms, each on its own Spark Connect
  with equal resources.
- **Compaction**: the Fusion arm's crons are set once at the start (`--compaction`), and Fusion runs
  them. The Spark arm's `rewrite_data_files` runs on `--spark-cron`, on a long-lived Spark driver in
  Kind.

The sets: set k inserts dbgen's `lineitem.tbl.u<k>` (SF x 1,500 orders) and updates SF x 2,250
orders, about 40 % inserted rows and 60 % updated rows. 80 % of the updated orders are S0 orders,
evenly strided; 20 % are orders of set k-1 (none for set 1). Every set is fixed in advance.

## Resources

Both arms' compaction get the same Spark settings: driver 1g, executors 8g with 1 core
(`--executor-memory`; Fusion's production 4g gets the Spark arm's executors OOMKilled at SF 50
until its rewrites fail) and a memory overhead of 0.15 (as the stack's container; Spark's default
0.10 gets them OOMKilled at SF 50), dynamic allocation, at most
`--parallelism` executors, and no limit on executor failures (`spark.executor.maxNumFailures`): a
lost executor is replaced and its tasks retried, up to `spark.task.maxFailures` (4) per task.
Each arm's pods run in their own namespace (`spark`, `spark-arm`).

The two arms run at the same time on one machine. The pods have fixed requests, but MinIO, the
disk and the Docker VM are shared, so one arm's work can slow the other's a little. Give Docker
enough CPU and memory for both arms' executors, both drivers, the two query engines (`local[4]`, 4
cores and 24 GB each) and the stack.

## Results

`DIR/result/pf-bm/<YYYY-MM-DD>-<n>/`:

| File | Content |
| --- | --- |
| `query-FUSION.csv`, `query-SPARK.csv` | `time` (Q1 start, UTC), `runtime` (ms; empty when the query failed), `compaction_time` (ms: the arm's compaction runs that ended by `time`, summed), `status` (`SUCCESS` or `FAILED`) |
| `commits-FUSION.csv`, `commits-SPARK.csv` | One row per commit on the arm's table: `time` (UTC; a compaction's is the end of its run), `type` (Fusion: `ingestion`, `lite`, `medium`, `full`; Spark: `ingestion`, `rewrite_data_files`), `detail` (ingestion: set and rows updated; compaction: `SUCCESS` or `FAILED`). A compaction also has `start`, the `executors` that ran, `memory_bytes` (peak working set of driver and executors) `cores` (requested by those executors) and `core_seconds` (each executor's requested cores times how long it ran during the run) |
| `result.json` | Every setting of the run, its arms, start and end |
| `snapshots-FUSION.json`, `snapshots-SPARK.json` | Each arm's snapshots at the end of the run: `timestamp-ms`, `operation`, `summary` |
| `processes-FUSION.json` | Fusion's runs of the table as its REST API lists them, with their summaries |
| `health-FUSION.json`, `health-SPARK.json` | Each arm's health history as Fusion checked it (`health-history` API, last 7 days): score, each check's value and the compaction run of every checked snapshot |
| `prepared.properties` | `sf`, `sets` and `cdc.share` of the last `prepare` (absent when this checkout never ran `prepare`) |
| `report.html` | The summary and graphs of `plot.py` |
| `logs/` | The benchmark's log, the stack's and the Spark pods' logs |

### Graph

```shell
tools/fusion-perf/scripts/plot.py DIR/result/pf-bm/<YYYY-MM-DD>-<n> [--sf N]
```

writes `report.html` into the run's directory; `run` calls it at the end, and it can be rerun on a
run that is still going. It opens with a summary: the scale factor (`--sf`, else `sf` of
`prepared.properties`, which `run` copies from the last `prepare` into the run's directory), the
compaction crons from `result.json`, and Fusion against Spark for the mean compaction duration, the
total compaction duration and `core_seconds`, and the mean Q1 latency, each change as (Fusion -
Spark) / Spark. Then Q1 latency over time, both arms in one chart, then each arm in its own chart.
Each commit of `commits-<ARM>.csv` is a cross under the line, one colour per type, with a dotted
line up to the latency line at the commit's time. A last chart has one point per compaction run at
its commit time: its `core_seconds` (runs written before `core_seconds` existed are left out).
Times are in IST (UTC + 5:30). Zoom by dragging, double-click to reset, hover for details, click a
legend entry to hide it. Failed queries are left out of the mean Q1 and counted per arm. A health
chart has each arm's health score at every snapshot Fusion checked during the run, with Fusion's
Warning and Critical limits (Fusion checks the Spark arm's table too). Last, a
table of what each compaction did, from `snapshots-<ARM>.json` and `processes-FUSION.json`: data
and delete files before its first commit, data files and GB rewritten, Fusion's read-only files,
files written, delete files removed and added, and files after. It needs Python 3 only; the page
loads plotly.js from its CDN.

A Fusion run is one optimizing process (skipped ones are not recorded). A Spark run is one
`rewrite_data_files` call. Failed runs of both are recorded and logged. Only Fusion runs created
after the benchmark run started are recorded, and Fusion runs still going when the sets run out
are waited for (up to 1 hour), as a running Spark compaction is. `run` exits with 1 when a query
failed.

## One step at a time

`Main` also runs one step once, on a stack that `run` set up (see its javadoc):
`--arm FUSION|SPARK --ingestion|--compaction|--query --run-dir DIR`.

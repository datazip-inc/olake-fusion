# Compaction regression CI test (KR2), extensible to the benchmark

| Owner | Status | Updated | Source |
| --- | --- | --- | --- |
| Ashi Sharma | Draft | 2026-12-04 | `~/workrepos/feature-docs/KR 2- dev design doc.md` |

Related: the KR1 query benchmark (issue #117, PR #131, branch `chore(tests)/performance-bm`, module
`tools/pf-benchmark`, design in `dev/design-docs/117-pf-benchmark/design.md`).

## 1. Goal

- Catch compaction-duration regressions in Fusion before a release.
- Runs on every push to `staging` and `master`.
- Out of scope now: load testing, the Spark arm, queries, correctness of query results.
- Must extend to the full benchmark (Fusion vs Spark compaction, then queries) without a rewrite.

## 2. Key decision: CI test first, benchmark built on top

- Build order: this CI test lands first, as a new module `tools/fusion-perf`, on a fresh branch
  from `staging`. The benchmark is rebuilt later as a second driver in the same module.
- The module has two layers:
  - **Core** (`io.olake.fusion.perf.core`): reusable building blocks with no CI or benchmark
    logic: config, S0 load, CDC ingestion, Fusion table config, Fusion API client, on-demand
    compaction trigger, rollback, results files.
  - **Drivers**: thin orchestration over the core.
    - `io.olake.fusion.perf.regression` (now): one-shot, sequential, Fusion only, compaction only,
      ends with a verdict against the baseline.
    - `io.olake.fusion.perf.benchmark` (later): cron-driven, long-running, Fusion and Spark arms,
      queries.
- Rule for the core: every class must be usable by both drivers. No class reads a CI-only setting,
  and none assumes one arm or one engine.
- PR #131 (`tools/pf-benchmark`) stays open and is not a dependency. The core takes over the pieces
  this test needs from it (`S0Loader`, `Ingestion`, `CdcSetApplier`, `InputSets`, `FusionApi`,
  `FusionArmConfigurer`, `Rollback`, `prepare_inputs.py`), cleaned up to fit the core rule. The
  benchmark later moves onto the core instead of keeping its own copies.
- Outside the default build: own Maven profile, so Fusion builds and images do not change.

## 3. Flow (one CI run)

1. Start infra: Kind, MinIO, one REST catalog, and Fusion via OLake-Helm with the Fusion and
   Fusion-Spark images built from this commit.
2. Prepare inputs: TPC-H `lineitem` at scale factor `SF` and `n` CDC sets (`prepare_inputs.py`).
   Cache them with `actions/cache`, keyed by `SF`, `n` and the script's hash.
3. Register the catalog in Fusion (optimizer group `spark-container`).
4. Write S0 (core `S0Loader`).
5. Ingest sets 1..n in a loop (core `Ingestion`, called n times, not on a cron). Record the
   snapshot id of Sn.
6. For each type in [Minor (Lite), Major (Medium), Full]:
   - Repeat `R` times (default 3):
     1. Roll the table back to Sn.
     2. Trigger exactly one Fusion run of this type (section 4).
     3. Wait for it to finish, then disable Fusion on the table.
     4. Record its duration and check the guard (section 5).
   - Take the median of the `R` durations.
7. Compare each type's median with the baseline (section 6). Print a table: type, baseline,
   current, change in %, pass or fail.
8. On pass: update and upload the baseline artifact.
9. On pass and on fail: upload a results artifact (`compaction-results-<run id>`) for debugging.
   It holds every repeat's process id, type, status, duration and its breakdown, files in and out,
   the verdict table, and the Fusion server and optimizer logs. The baseline artifact holds only
   the history of passing runs; the results artifact is per run and is never read back by CI.
10. Exit 0 on pass, 1 on fail.

## 4. Triggering one Fusion run on demand

Fusion compacts only when a cron fires; there is no "run now" API. So:

- Set table properties (core `FusionTableConfig`): `self-optimizing.enabled=true`, the cron of the
  type under test to `* * * * *` (every minute), the other two crons empty,
  `self-optimizing.quota=1.0`, target size from config.
- Poll Fusion's optimizing-processes API for the table (`FusionApi`) until a new process appears
  that started after the trigger and reaches a final status.
- Then disable optimization at once (`FusionTableConfig`), so the next cron fire does not start a
  second run. A run that the next tick already marked `PENDING` is closed without commit.
- Checks that fail the CI run (reported as an error, not as a regression):
  - Process status is not `SUCCESS` (`FAILED`, `CLOSED`, ...).
  - Process type is not the expected type. Fusion can plan a different type, or `SKIPPED`, when
    planning starts more than 60 s after the cron tick
    (`fusion-ams/.../scheduler/inline/README.md`, "The planner checks the crons again later").
    Retry the trigger once before failing.
  - No final status before a timeout (config value).
- Why rollback to Sn works: after rollback, Fusion's `lastOptimizedSnapshotId` (the previous run's
  target) differs from the current snapshot (Sn), so the next cron fire plans the table again.

## 5. What is measured

Source: `GET /api/ams/v1/tables/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes`
(`OptimizingProcessInfo`) and, per process, its `/tasks` (`OptimizingTaskInfo`).

- Primary metric: the process `duration`, the value OLake-UI shows as run duration. It is
  `finishTime - startTime`, where `startTime` is the `table_process` row's create time, written at
  the cron tick (`markAsPending`) (`IcebergTableDescriptor.java:876-884`). So it includes waiting
  for an optimizer poll, planning, task execution and commit.
- Breakdown, stored for diagnosis only (not compared), from the task list:
  - wait and plan = earliest task `startTime` - process `startTime`;
  - execution = latest task `endTime` - earliest task `startTime`;
  - commit = process `finishTime` - latest task `endTime`.
- Also stored: `inputFiles` and `outputFiles` (count and size), `totalTasks`, `successTasks`.
- Guard against a "fast because it did nothing" result: a run counts only if its `inputFiles`
  count is above 0, its `outputFiles` count is above 0, and the table has a new snapshot committed
  by the run. Otherwise the CI run fails with an error (not a regression).

## 6. Baseline and verdict

- Storage: GitHub Actions artifact `compaction-baseline-<branch>` (one per branch: `staging`,
  `master`), retention 90 days.
- Content, one JSON file:
  - `fingerprint`: `SF`, `n`, `R`, runner label, optimizer resources (from the Helm values), CDC
    mix, and the regression config hash.
  - `history`: per type, the medians of the last `K` passing runs (`K = 5`), each with the commit
    SHA and date.
- Fetch: newest non-expired artifact of that name via `gh api`
  (`/repos/{repo}/actions/artifacts?name=...`), then download it.
- Baseline per type = median of `history[type]` (the last 5 passing runs).
- Rules:
  - No artifact, expired artifact, or fingerprint mismatch: pass, and start a new history (first
    run).
  - Fail when `current > baseline × 1.10` (margin 10 %). Faster runs pass and are logged as
    "improved".
  - One type failing fails the run.
- Update on pass: append the current medians to each type's history, keep the last `K`, upload.
  On fail: do not touch the baseline.
- Why the median of the last 5: a slow drift (each run a little slower than the last) cannot move
  the baseline in one step, and one outlier run does not skew it.
- The baseline logic is a pure class (`Baseline`), so it is unit tested without CI.

## 7. CI workflow

- New workflow `.github/workflows/compaction-regression.yml`.
- Trigger: `push` to `staging` and `master`, plus `workflow_dispatch` (to test from any branch
  without saving a baseline).
- Runner: GitHub-hosted `ubuntu-latest`.
- `concurrency: compaction-regression-${{ github.ref_name }}`, `cancel-in-progress: false`, so two
  runs on the same branch never race on the baseline.
- Permissions: `actions: read` (fetch artifacts); uploads need no extra permission.
- Steps: build Fusion and Fusion-Spark images, build `tools/fusion-perf`, create Kind, load images,
  install Helm chart (OLake-Helm pinned to a ref), run `--all`, upload artifacts, teardown.
- Job summary: the result table from section 3, step 7, written to `$GITHUB_STEP_SUMMARY`.

## 8. Module layout: `tools/fusion-perf`

Core (`io.olake.fusion.perf.core`), shared with the future benchmark:

- `PerfConfig`: loads and checks one properties file; each driver reads its own key prefix.
- `TableSetup`: create `lineitem` (format v2, identifier fields `l_orderkey`, `l_linenumber`).
- `S0Loader`: write S0 once; mark the S0 snapshot in its summary.
- `InputSets`, `CdcSetApplier`, `Ingestion`: apply CDC set k + 1 as one commit; the set number is
  read from the snapshot summary (resume-safe, as in the benchmark design D-3).
- `FusionApi`: login, register catalog, list optimizing processes and their tasks.
- `FusionTableConfig`: set or clear the optimizing table properties (enabled, crons, quota,
  target size).
- `CompactionEngine` (interface): `CompactionResult compactOnce(Table table, CompactionType type)`.
  - `FusionCompaction` implements it (section 4).
  - The benchmark later adds `SparkCompaction` behind the same interface.
- `CompactionResult`: engine, type, status, start, end, duration and its breakdown, files in and
  out.
- `Snapshots`: find Sn and S0, `rollbackTo(table, snapshotId)`.
- `ResultsFile`: write rows to object storage or a local file.

Regression driver (`io.olake.fusion.perf.regression`), this work:

- `RegressionRun`: section 3, steps 4 to 10.
- `Baseline`: load, compare, update (section 6). Pure logic plus one JSON file.
- `Main`: modes `--prepare` (load + ingest to Sn) and `--regression` (compaction loop + verdict);
  `--all` runs both. Splitting them lets a developer ingest once and repeat the compaction loop
  locally.

Other files:

- `scripts/prepare_inputs.py`: TPC-H inputs and CDC sets (taken from the benchmark branch).
- `k8s/`: MinIO + one REST catalog, Helm values for Fusion in CI.
- `README.md`: run it locally on Kind, the same way CI does.

Config keys:

| Key | Meaning | Value |
| --- | --- | --- |
| `regression.sf` | TPC-H scale factor | Variable, decided later |
| `regression.sets` | `n`, CDC sets before compaction | Variable, decided later |
| `regression.cdc-mix` | Share of RF1 inserts vs RF3 updates per set (KR2 doc names RF3) | Variable, decided later |
| `regression.repeats` | `R`, runs per type | 3 |
| `regression.margin` | Allowed slowdown over the baseline median, relative | 0.10 |
| `regression.history-size` | `K`, passing runs in the baseline median | 5 |
| `regression.run-timeout` | Max wait for one Fusion run | Variable |
| `regression.types` | Types to run | `minor,major,full` |

## 9. Building the benchmark on top (later)

The benchmark pseudo-flow (ingestion, Fusion compaction, Spark compaction, query) adds only these,
without changing the core contracts:

- `SparkCompaction implements CompactionEngine` (Spark `rewrite_data_files`, same resources as the
  Fusion optimizer). The regression driver can then also compare Fusion vs Spark on the same Sn by
  listing both engines in config.
- `QueryRunner` in the core: Q1 on Spark SQL, returns runtime. The regression driver can call it
  after each compaction, before rollback.
- `io.olake.fusion.perf.benchmark` driver: cron modes (`--ingestion`, `--compaction`, `--query`,
  `--stop`) and two arms, built from the same core classes.
- Same infrastructure: Kind + MinIO + OLake-Helm locally, EKS + S3 later.
- PR #131 is then reworked onto this module; its design decisions (two catalogs, CSV results,
  usage metrics) stay in the benchmark driver, not in the core.

## 10. Risks

- Runner noise: GitHub-hosted runners vary a lot, often more than 10 % between runs. With a 10 %
  margin, expect false failures until the data size makes runs long enough. Watch the first runs;
  if they flake, raise `R`, grow `SF` and `n`, or move to a self-hosted runner.
- Wait time in the metric: the process `duration` starts at the cron tick, so it includes up to
  one optimizer poll interval of waiting before planning (section 5). On short runs this wait can
  exceed 10 % on its own. If it does, gate on `duration` minus the wait-and-plan part instead; the
  breakdown is already stored.
- Fixed overhead: on small data, planning, scheduling and commit time dominate the duration.
  Choose `SF` and `n` so execution dominates.
- Major may plan nothing on some data shapes (no file over the delete threshold). Then the type
  check (section 4) or the guard (section 5) fails the run. Pick `n` and the CDC mix so every type
  plans work.
- Fusion maintenance commits (dangling delete cleaning, on by default) can add snapshots during the
  test. Turn them off on the test table, or accept: they are not optimizing processes and do not
  change the measured duration.
- Rollback leaves the rolled-back runs' files as orphans. Harmless: the cluster is thrown away.
- Baseline loss: no push to a branch for 90 days expires the artifact; the next run is a first run.
- Branch merges: a `staging` to `master` merge compares against `master`'s own history; the first
  run after a fingerprint change always passes.

## 11. Open points

| # | Point | Owner |
| --- | --- | --- |
| 1 | `SF`, `n` and the CDC mix (variables for now) | Ashi Sharma |
| ~~2~~ | ~~Error margin~~ Answered: 10 % over the median of the last 5 passing runs | Ashi Sharma |
| ~~3~~ | ~~PR #131~~ Answered: keep it open for now, update later. This work starts on a fresh branch from `staging` | Ashi Sharma |
| ~~4~~ | ~~API fields~~ Answered in section 5: process `startTime`, `finishTime`, `duration`, files in and out; per task `startTime`, `endTime`, `costTime`. No queue-wait field; derived from the task list | Implementer |

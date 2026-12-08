# fusion-perf: compaction performance regression test

Catches compaction performance regressions in Fusion before a release (issue #133). On a fixed TPC-H
workload it runs Fusion's Lite (Minor), Medium (Major) and Full compaction once each and compares
each run's duration with the median of the last 5 passing runs. The KR1 benchmark (#117) is to be
rebuilt later on the same core.

The workload is a pre-built **dataset**: a TPC-H `lineitem` table at Sn (S0 plus `n` CDC sets),
written once by hand with `--build-dataset` and stored under `<regression.dataset-root><id>/` with a
`dataset.json` that describes it. A run checks it (the integrity check), registers its own table
on the dataset's Sn metadata, and lets Fusion compact it as any table: every read, write and commit
happens under the dataset's location, as in production. At the end the run rolls its table back to
Sn. The table stays registered and the files the run wrote stay in the dataset's directory; they
are not referenced by Sn, so the next run, registering from the same Sn metadata, does not see
them.

- `io.olake.fusion.perf.core`: reusable building blocks: config, S0 load, CDC ingestion (TPC-H RF1
  inserts, RF3 updates as equality delete + insert), Fusion API, on-demand Fusion compaction
  (`CompactionEngine`), rollback.
- `io.olake.fusion.perf.regression`: the CI test built from them.

The module is not part of the default build; it is built with the `fusion-perf` profile.

## In CI

`.github/workflows/performance-regression.yml` runs on every push to `staging` and `master`, and by
hand (`workflow_dispatch`) on any branch. Every run waits for approval from a reviewer of the
`integration-tests` environment. A red run is a signal: it blocks no PR and no release; check the
last run on `master` before releasing.

| Run | Compared with | Saves a baseline |
| --- | --- | --- |
| Push to `staging` or `master` | That branch's `performance-baseline-<branch>` artifact | Yes, on exit code 0 (kept 90 days) |
| Manual run, any branch | `performance-baseline-master` | Never |

The dataset is in AWS S3. The workflow needs these repository variables; without them every run
ends with `ERROR  setup  repository variables not set: ...`:

| Variable | Meaning |
| --- | --- |
| `PERF_AWS_ROLE_ARN` | IAM role the workflow assumes through GitHub OIDC: read, write and list on `datasets/` and `warehouse/`; maximum session at least 4 hours |
| `PERF_AWS_REGION` | Region of the bucket |
| `PERF_BUCKET` | Bucket with `datasets/<id>/` (runs commit into it) and `warehouse/` (the catalog's default location) |
| `PERF_DATASET` | Dataset id to run on |
| `PERF_RUNNER` | Runner label, default `ubuntu-latest`. A self-hosted runner in the bucket's region keeps S3 traffic out of the measured durations |

Every run uploads `performance-results-<run id>`: `results.json` (each type's process id, duration
or error, and the verdict lines) and `logs/` (Fusion server and optimizer logs, with the AWS
credentials cut out).

## Reading the result

The job summary has one line per type:

| Line | Exit code | Meaning | What to do |
| --- | --- | --- | --- |
| `PASS  <type>  baseline <b> s  current <c> s  <±x> %` | 0 | Within the margin | Nothing |
| `IMPROVED  <type>  ...  -<x> %` | 0 | Faster than the baseline | Check the speed-up is expected |
| `PASS  <type>  first run: new baseline (current <c> s)` | 0 | No baseline, an expired one, or other settings | Nothing; this run cannot catch a regression |
| `FAIL  <type>  baseline <b> s  current <c> s  +<x> %` | 1 | Slower than baseline × (1 + `regression.margin`) | Re-run once: runners are noisy and each type runs once. Fails again: find the commit that slowed it, compare the Fusion logs with the last green run's |
| `ERROR  <type>  run FAILED: <reason>` | 2 | The Fusion run failed, closed or was cancelled | Read the Fusion logs in the results artifact |
| `ERROR  <type>  expected MINOR, got SKIPPED` | 2 | Fusion planned another type, or skipped | Read the Fusion logs; check the cron timing |
| `ERROR  <type>  no run finished within 30m` | 2 | No final status in time | Read the Fusion and optimizer logs |
| `ERROR  <type>  run committed nothing` | 2 | The run found nothing to compact | Check the workload settings |
| `ERROR  <type>  2 runs committed on the same snapshot` or `unexpected snapshots after the base: ...` | 2 | More than one Fusion commit after Sn | Read the Fusion logs |
| `ERROR  setup  integrity of setup failed: <what is missing>` | 2 | The dataset was changed: `dataset.json`, the Sn metadata, the Sn snapshot (missing or not current) or a file it references is missing | Rebuild the dataset by hand with `--build-dataset` (a new id), then point `PERF_DATASET` at it |
| `ERROR  setup  <step>: <message>` | 2 | Stack, configuration, load, ingestion or baseline fetch failed | Re-run; read the step log |

On exit code 1 or 2 the baseline is not changed. To start a branch's baseline again, delete its
`performance-baseline-<branch>` artifact.

## Settings

`config/regression.properties`. A new dataset, other workload settings (`regression.sf`,
`regression.sets`, `regression.cdc-mix` of the `--prepare` table), the runner, the stack's Fusion
config or the optimizer parallelism start a new baseline.

| Key | Default | Meaning |
| --- | --- | --- |
| `regression.dataset` | empty | Dataset id to run on; empty: the table `--prepare` builds (`table.name`) |
| `regression.dataset-root` | `s3://warehouse/perf/datasets/` | Where datasets live |
| `regression.sf` | 0.1 | TPC-H scale factor of the `--prepare` table (0.1 is about 600k rows) |
| `regression.sets` | 20 | CDC sets ingested after S0 by `--prepare`; compaction runs on the last one's snapshot (Sn) |
| `regression.cdc-mix` | 0.4 | Share of RF1 insert rows per set; the rest are RF3 updates |
| `regression.margin` | 0.10 | Allowed slowdown over the baseline median |
| `regression.history-size` | 5 | Passing runs kept in the baseline |
| `regression.run-timeout` | 30m | Max wait for one Fusion run |
| `regression.types` | `minor,major,full` | Types to measure; always run in the order Minor, Major, Full |
| `dataset.sf`, `dataset.sets`, `dataset.cdc-mix` | 10, 20, 0.4 | Workload `--build-dataset` writes; prepare the inputs with the same values |
| `dataset.generator` | the pinned dbgen mirror | Recorded in `dataset.json` |

The other keys point at the integration-test stack from the host (Fusion on 11630, Postgres on
15432, MinIO on 19000, catalog `olake_iceberg`). Without `s3.endpoint` the tool uses AWS S3, and
without `s3.access-key-id` the AWS default credentials.

## Build a dataset (manual, once per dataset version)

Not part of CI. On a machine you control, with the stack up and the target storage reachable
(MinIO, or S3 with credentials that can write `datasets/`):

```shell
# TPC-H inputs at the dataset.* settings (dbgen as in "TPC-H inputs" below)
./dbgen -f -s 10 -T L && ./dbgen -f -s 10 -U 20
python3 tools/fusion-perf/scripts/prepare_inputs.py --sf 10 --sets 20 --rf1-share 0.4 \
  --s0 lineitem.tbl --updates . --out /tmp/perf-inputs

# regression.dataset names the new dataset; use a new id for every rebuild
# (perf: the function of "Run it locally" below)
PERF_TOOL_COMMIT=$(git rev-parse HEAD) perf --build-dataset --inputs /tmp/perf-inputs
```

It writes the table and `dataset.json` under `<regression.dataset-root><id>/`, checks them, and
drops the build table from the catalog (the files stay). Rerun after a failure: it resumes after
the last applied set. Build in a MinIO bucket named like the S3 bucket: Iceberg metadata holds
absolute paths (`s3://<bucket>/...`), so the dataset can then be copied to S3 unchanged
(`aws s3 sync`).

## Try phase: several cycles on a fresh stack each

`scripts/try_cycles.sh [cycles]` runs `--regression` on a dataset for 3 cycles (default), tearing
the core stack down with `stack.sh down --keep-storage` (MinIO keeps the dataset) and bringing it up
between cycles. It writes each cycle's `results.json`, `timings.csv` (bring-up, run and tear-down
seconds) and `summary.txt` (per type: median, mean, min, max, max/min) under
`tools/fusion-perf/target/try-cycles`. Set `CONFIG` to settings with `regression.dataset`. A plain
`stack.sh down` removes MinIO's data, the dataset with it.

## Run it locally, the same way CI does

From the repository root, with Docker running, JDK 17 and Python 3:

```shell
# 1. Build Fusion, the optimizer image and the tool
make integration-test-build integration-test-images
./mvnw -q -Pfusion-perf,skip-dashboard-build -Drat.skip=true -DskipTests \
  -pl tools/fusion-perf package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt

# 2. Inputs: small synthetic data for a quick run (CI runs on a pre-built dataset instead; see "Build a dataset")
python3 tools/fusion-perf/scripts/prepare_inputs.py --synthetic --s0-rows 20000 --sets 20 \
  --sf 0.1 --out /tmp/perf-inputs

# 3. Start the core stack: Fusion, Postgres, MinIO and the Spark optimizer on Kind
./integration-tests/scripts/stack.sh up --core

# 4. Load S0 and ingest the sets, then run the test
perf() { java -cp "tools/fusion-perf/target/classes:$(cat tools/fusion-perf/target/classpath.txt)" \
  io.olake.fusion.perf.regression.Main "$@"; }
perf --all --inputs /tmp/perf-inputs --baseline-out /tmp/perf-baseline.json
./integration-tests/scripts/stack.sh down

# 5. Compare a later build with that baseline, on a fresh stack
./integration-tests/scripts/stack.sh up --core
perf --all --inputs /tmp/perf-inputs --baseline-file /tmp/perf-baseline.json
./integration-tests/scripts/stack.sh down
```

### TPC-H inputs: dbgen mirror, not TPC's official tools

Datasets are built from inputs generated with `dbgen` from [`electrum/tpch-dbgen`](https://github.com/electrum/tpch-dbgen),
pinned to commit `32f1c1b92d1664dba542e927d23d86ffa57aa253`. That is a GitHub copy of TPC's
generator, not TPC's official download:

| | Mirror (used) | TPC official |
| --- | --- | --- |
| Source | GitHub, public, pinned commit | [TPC-H Tools](https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp), after registration and accepting TPC's license |
| dbgen version | 2.14.0 (printed by `dbgen`) | 3.0.1 |
| Access | `git clone`, no secret | no public download URL |

What this means:

- The data is TPC-H shaped (`lineitem` rows, RF1 inserts, keys for RF3 updates) and repeatable,
  because the commit is pinned. That is all the regression test needs: every run compares against
  runs made with the same generator.
- It is not necessarily identical to what dbgen 3.0.1 generates, and the durations are not TPC-H
  benchmark results. Do not publish them as such.
- Changing the generator (another commit, or the official tools) changes the inputs: build a new
  dataset under a new id, which starts a new baseline.

`--prepare` resumes after the last applied set, so it can be run again. On the `--prepare` table,
`--regression` needs a fresh stack each time: after a Full run, Fusion skips a Minor on the unchanged Sn, which the test reports
as `ERROR  minor  expected MINOR, got SKIPPED`. On a dataset, each run registers a table under a new
name, so the same stack can run it again.

To check a branch against the `master` baseline, start the workflow by hand on that branch.

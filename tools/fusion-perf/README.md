# fusion-perf: compaction performance regression test

Catches compaction performance regressions in Fusion before a release (issue #133). On a fixed TPC-H
workload it runs Fusion's Lite (Minor), Medium (Major) and Full compaction once each and compares
each run's duration with the median of the last 5 passing runs. The KR1 benchmark (#117) is to be
rebuilt later on the same core.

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

Every run uploads `performance-results-<run id>`: `results.json` (each type's process id, duration
or error, and the verdict lines) and `logs/` (Fusion server and optimizer logs).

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
| `ERROR  setup  <step>: <message>` | 2 | Stack, configuration, load, ingestion or baseline fetch failed | Re-run; read the step log |

On exit code 1 or 2 the baseline is not changed. To start a branch's baseline again, delete its
`performance-baseline-<branch>` artifact.

## Settings

`config/regression.properties`. Changing `regression.sf`, `regression.sets` or `regression.cdc-mix`
(or the runner image, the stack's Fusion config or the optimizer parallelism) starts a new baseline.

| Key | Default | Meaning |
| --- | --- | --- |
| `regression.sf` | 0.1 | TPC-H scale factor (0.1 is about 600k rows) |
| `regression.sets` | 20 | CDC sets ingested after S0; compaction runs on the last one's snapshot (Sn) |
| `regression.cdc-mix` | 0.4 | Share of RF1 insert rows per set; the rest are RF3 updates |
| `regression.margin` | 0.10 | Allowed slowdown over the baseline median |
| `regression.history-size` | 5 | Passing runs kept in the baseline |
| `regression.run-timeout` | 30m | Max wait for one Fusion run |
| `regression.types` | `minor,major,full` | Types to measure; always run in the order Minor, Major, Full |

The other keys point at the integration-test stack from the host (Fusion on 11630, Postgres on
15432, MinIO on 19000, catalog `olake_iceberg`).

## Run it locally, the same way CI does

From the repository root, with Docker running, JDK 17 and Python 3:

```shell
# 1. Build Fusion, the optimizer image and the tool
make integration-test-build integration-test-images
./mvnw -q -Pfusion-perf,skip-dashboard-build -Drat.skip=true -DskipTests \
  -pl tools/fusion-perf package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt

# 2. Inputs: small synthetic data for a quick run (CI uses TPC-H dbgen; see the workflow)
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

`--prepare` resumes after the last applied set, so it can be run again. `--regression` needs a fresh
stack each time: after a Full run, Fusion skips a Minor on the unchanged Sn, which the test reports
as `ERROR  minor  expected MINOR, got SKIPPED`.

To check a branch against the `master` baseline, start the workflow by hand on that branch.

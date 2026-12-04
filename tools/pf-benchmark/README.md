# pf-benchmark: query runtime, vanilla Spark vs Fusion compaction

Runs the same CDC workload (TPC-H `lineitem`: RF1 inserts, RF3 updates written as equality delete
plus insert) against two Iceberg tables. One table, the **Spark arm**, is compacted by Spark
`rewrite_data_files`; the other, the **Fusion arm**, is compacted by Fusion. TPC-H Q1 runs on both
tables on a cron. The benchmark records each query's runtime, and each compaction run with the
resources it used. Issue #117; the design doc is on Confluence.

Both arms always run Spark on Kubernetes, in a cluster where Fusion is installed with the
OLake-Helm chart (Kind locally, EKS later). The Spark arm runs with exactly the Fusion optimizer's
resources: `--check` compares them key by key and refuses to start the benchmark otherwise.

The module is not part of the default Fusion build. Build it with the `pf-benchmark` profile. The
image is built on `olakego/fusion-spark`, the Fusion optimizer's image, so both arms run the same
Spark build (Spark 3.5.8, Scala 2.12, Java 17):

```shell
./mvnw -Pskip-dashboard-build,pf-benchmark -Drat.skip=true -DskipTests clean package -pl tools/pf-benchmark
docker build -t olakego/fusion-pf-benchmark:local tools/pf-benchmark
kind load docker-image olakego/fusion-pf-benchmark:local   # local Kind cluster
```

## Run it yourself, from scratch (local Kind cluster)

Every command below runs from the root of the `olake-fusion` checkout unless it says otherwise.
Expect about an hour the first time (image pulls).

### 0. Prerequisites

- Docker with at least 8 GB of memory and 4 CPUs for its VM; more makes the run less noisy.
- `kind`, `kubectl`, `helm`, Java 17, Python 3, `git`, `make`, a C compiler (for `dbgen`).
- A checkout of OLake-Helm (`helm/olake` chart). Below, `$OLAKE_HELM` is its path.

**Use a kubeconfig that holds only the benchmark cluster.** `--check` and `--stop` act on the
current kubectl context; with your normal kubeconfig they could act on a real cluster.

```shell
export KUBECONFIG=/tmp/kind-pf.kubeconfig   # in every shell you use for the benchmark
export OLAKE_HELM=~/workrepos/helm
```

### 1. Create the cluster

```shell
kind create cluster --name pf-benchmark
kubectl config current-context        # must print kind-pf-benchmark
```

### 2. Prepare the inputs

With TPC-H `dbgen` (SF 1, 720 sets for 24 hours at one set every 2 minutes). `electrum/tpch-dbgen`
is a community mirror of TPC's dbgen 2.14.0 with build fixes; the official generator is in the TPC-H
Tools package from tpc.org (registration required). Clone it outside the repository:

```shell
[ -d /tmp/tpch-dbgen ] || git clone https://github.com/electrum/tpch-dbgen.git /tmp/tpch-dbgen
make -C /tmp/tpch-dbgen CC="gcc -std=gnu89"   # GCC 14+ rejects dbgen's old C without -std=gnu89
(cd /tmp/tpch-dbgen && ./dbgen -f -s 1 -T L && ./dbgen -f -s 1 -U 720)
python3 tools/pf-benchmark/scripts/prepare_inputs.py --sf 1 --sets 720 \
  --s0 /tmp/tpch-dbgen/lineitem.tbl --updates /tmp/tpch-dbgen --out /tmp/pf-inputs
```

Or small synthetic data for a first smoke run (no `dbgen`):

```shell
python3 tools/pf-benchmark/scripts/prepare_inputs.py --synthetic --s0-rows 2000 --sets 30 \
  --sf 0.04 --out /tmp/pf-inputs
```

### 3. Start MinIO and the two REST catalogs, upload the inputs

```shell
kubectl apply -f tools/pf-benchmark/k8s/local-infra.yaml
kubectl -n pf-infra rollout status deploy/minio deploy/rest-spark deploy/rest-fusion
kubectl -n pf-infra port-forward svc/minio 9000:9000 >/dev/null 2>&1 &
MC_IMAGE=olakego/minio:RELEASE.2025-04-03T14-56-28Z   # has the mc client; minio/mc is gone from Docker Hub
docker run --rm --network host -v /tmp/pf-inputs:/inputs --entrypoint sh $MC_IMAGE -c \
  "mc alias set m http://localhost:9000 admin password && mc mb -p m/bench && \
   mc cp -r /inputs/ m/bench/tpch/sf1/"
mc() { docker run --rm --network host --entrypoint sh $MC_IMAGE -c \
  "mc alias set m http://localhost:9000 admin password >/dev/null && mc $*"; }   # used in step 11
```

On macOS, `--network host` does not reach the port-forward; use `mc` installed locally
(`brew install minio/stable/mc`, then `mc alias set m http://localhost:9000 admin password`) and
run the `mc` commands directly instead.

### 4. Install Fusion with OLake-Helm

```shell
helm install olake $OLAKE_HELM/helm/olake --namespace olake --create-namespace \
  -f tools/pf-benchmark/k8s/helm-values-local.yaml
kubectl -n olake get pods -w          # wait until olake-fusion-* and olake-fusion-optimizer-* are Running
```

`k8s/helm-values-local.yaml` turns Fusion on and sets 1g executors so both arms fit a laptop. The
Spark arm must use the same values (step 7); `--check` enforces it.

### 5. Register the Fusion-arm catalog in Fusion

Only the Fusion arm's REST catalog; Fusion must never see the Spark arm's (D-6).

```shell
kubectl -n olake port-forward svc/olake-fusion-rest 1630:1630 >/dev/null 2>&1 &
curl -s -c /tmp/fusion.cookies -H 'X-Request-Source: Web' -H 'Content-Type: application/json' \
  -d '{"user":"admin","password":"password"}' http://localhost:1630/api/ams/v1/login
curl -s -b /tmp/fusion.cookies -H 'X-Request-Source: Web' -H 'Content-Type: application/json' \
  -X POST http://localhost:1630/api/ams/v1/catalogs -d '{
    "name": "bench_fusion", "type": "rest", "optimizerGroup": "spark-container",
    "tableFormatList": ["ICEBERG"],
    "storageConfig": {"storage.type": "S3",
      "storage.s3.endpoint": "http://minio.pf-infra.svc.cluster.local:9000",
      "storage.s3.region": "us-east-1"},
    "authConfig": {"auth.type": "AK/SK", "auth.ak_sk.access_key": "admin",
      "auth.ak_sk.secret_key": "password"},
    "properties": {"uri": "http://rest-fusion.pf-infra.svc.cluster.local:8181",
      "io-impl": "org.apache.iceberg.aws.s3.S3FileIO", "s3.path-style-access": "true"},
    "tableProperties": {}}'
```

The admin credentials are the chart's `olakeUI.initUser.adminUser` (default `admin` / `password`).
Both calls must answer `"code":200`. Fusion tests the connection while registering; if the second
call returns an error (for example "Unable to load credentials"), no catalog was created. Check with
`curl -s -b /tmp/fusion.cookies -H 'X-Request-Source: Web' http://localhost:1630/api/ams/v1/catalogs`:
the list must contain `bench_fusion` before you go on.

### 6. Build the image and load it into Kind

```shell
docker pull olakego/fusion-spark:latest
./mvnw -Pskip-dashboard-build,pf-benchmark -Drat.skip=true -DskipTests clean package -pl tools/pf-benchmark
docker build -t olakego/fusion-pf-benchmark:local tools/pf-benchmark
kind load docker-image olakego/fusion-pf-benchmark:local --name pf-benchmark
```

### 7. Configuration and credentials

```shell
cp tools/pf-benchmark/config/benchmark.properties.example /tmp/benchmark.properties
```

Edit `/tmp/benchmark.properties` for this cluster:

```properties
input.location=s3://bench/tpch/sf1/
results.location=s3://bench/results/run-1/
s3.endpoint=http://minio.pf-infra.svc.cluster.local:9000
catalog.spark.uri=http://rest-spark.pf-infra.svc.cluster.local:8181
catalog.fusion.uri=http://rest-fusion.pf-infra.svc.cluster.local:8181
fusion.catalog=bench_fusion
fusion.kubernetes.namespace=olake
compaction.spark.executor.memory=1g      # the same as helm-values-local.yaml
query.spark.master=local[1]              # QUERY_CPU=1 below
```

Then create the namespace objects (CronJobs suspended, query pods at 0 replicas), the ConfigMap and
the Secret:

```shell
IMAGE=olakego/fusion-pf-benchmark:local FUSION_NAMESPACE=olake \
INGESTION_CRON='*/2 * * * *' COMPACTION_CRON='0 * * * *' \
COMPACTION_CPU_REQUEST=500m COMPACTION_MEMORY_REQUEST=2Gi COMPACTION_DRIVER_MEMORY=1g \
QUERY_CPU=1 QUERY_MEMORY=2Gi \
  envsubst < tools/pf-benchmark/k8s/pf-benchmark.yaml | kubectl apply -f -
kubectl -n pf-benchmark create configmap pf-benchmark-config --from-file=/tmp/benchmark.properties
kubectl -n pf-benchmark create secret generic pf-benchmark-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=admin --from-literal=AWS_SECRET_ACCESS_KEY=password \
  --from-literal=AWS_REGION=us-east-1 --from-literal=FUSION_USER=admin \
  --from-literal=FUSION_PASSWORD=password
```

The crons and the compaction pod's requests must match `benchmark.properties` and the Fusion
optimizer pod (`kubectl -n olake get deploy olake-fusion-optimizer -o jsonpath='{..resources}'`).

### 8. Load S0 and configure the Fusion arm (one-off Jobs)

```shell
oneoff() {  # oneoff <job name> <mode> <arm>
  JOB_NAME=$1 MODE=$2 ARM=$3 IMAGE=olakego/fusion-pf-benchmark:local \
    envsubst < tools/pf-benchmark/k8s/one-off-job.yaml | kubectl apply -f -
  # wait until the Job completes or fails (kubectl wait alone keeps waiting after a failure)
  until kubectl -n pf-benchmark get job/$1 -o jsonpath='{.status.conditions[*].type}' \
      | grep -qE 'Complete|Failed'; do sleep 10; done
  kubectl -n pf-benchmark logs job/$1 | grep -v 'Picked up'
}
oneoff load-spark --load spark
oneoff load-fusion --load fusion
oneoff fusion-setup --compaction fusion
```

Expected: "S0 loaded, 6001215 rows" for each arm at SF 1, then "Fusion arm optimizing properties
set".

### 9. Run the program from your machine (for --check and --stop)

`--check` and `--stop` run on your machine, because they call `kubectl`. `--stop` also reads the
tables and result files, so forward the services (MinIO is still forwarded from step 3) and use a
copy of the config with local addresses:

```shell
./mvnw -q -Pskip-dashboard-build,pf-benchmark dependency:build-classpath \
  -Dmdep.outputFile=/tmp/pf-cp.txt -Dmdep.includeScope=runtime -pl tools/pf-benchmark
kubectl -n pf-infra port-forward svc/rest-spark 18181:8181 >/dev/null 2>&1 &
kubectl -n pf-infra port-forward svc/rest-fusion 18182:8181 >/dev/null 2>&1 &
kubectl -n olake port-forward svc/olake-fusion-rest 1630:1630 >/dev/null 2>&1 &
kubectl -n olake port-forward deploy/olake-fusion-optimizer 4040:4040 >/dev/null 2>&1 &
sed -e 's#minio.pf-infra.svc.cluster.local:9000#localhost:9000#' \
    -e 's#olake-fusion-rest.olake.svc.cluster.local:1630#localhost:1630#' \
    -e 's#olake-fusion-optimizer.olake.svc.cluster.local:4040#localhost:4040#' \
    -e 's#rest-spark.pf-infra.svc.cluster.local:8181#localhost:18181#' \
    -e 's#rest-fusion.pf-infra.svc.cluster.local:8181#localhost:18182#' \
    /tmp/benchmark.properties > /tmp/benchmark-local.properties
pfb() {
  AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=password AWS_REGION=us-east-1 \
  FUSION_USER=admin FUSION_PASSWORD=password \
  JDK_JAVA_OPTIONS='--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED' \
  java -cp "tools/pf-benchmark/target/classes:$(cat /tmp/pf-cp.txt)" \
    io.olake.fusion.benchmark.Main --config /tmp/benchmark-local.properties "$@"
}
```

### 10. Start the benchmark

```shell
pfb --check
```

Or with a time limit: set `run.duration` (for example `3h`) in both config files and start it so it
survives your SSH session (put the step 9 commands in a file, here `~/pf-step9.sh`):

```shell
nohup bash -c 'source ~/pf-step9.sh; pfb --run --out ~/pf-bm-reports/run-1' > ~/pf-run.log 2>&1 &
```

`--run` does `--check`, waits `run.duration`, then does step 12 by itself. If that process dies
before the deadline, the run keeps going until you run `--stop`.

On a difference it exits 1 and lists every key with both values, for example
`spark.executor.memory: fusion=1g, spark=2g`; fix the config (or the manifest) and run it again.
When the resources match, it resumes the CronJobs and starts the query pods.

### 11. Watch it

```shell
kubectl -n pf-benchmark get cronjobs,jobs,pods
kubectl -n pf-benchmark logs deploy/query-spark -f
kubectl -n pf-benchmark logs deploy/query-fusion -f
mc cat m/bench/results/run-1/queries-spark.csv       # the mc function from step 3
mc cat m/bench/results/run-1/compactions-fusion.csv
```

Spark arm executor pods appear in `pf-benchmark` during each compaction, the Fusion optimizer's in
`olake`, with the same CPU and memory.

### 12. Stop and collect the results

```shell
pfb --stop --out ./pf-results/run-1
ls ./pf-results/run-1          # queries.csv  compactions.csv  report.txt
```

### 13. Next run, or clean up

Next run on the same tables: `pfb --rollback`, then set a new `run.id` and `results.location` in
both config files, recreate the ConfigMap, apply `k8s/pf-benchmark.yaml` again and run `pfb --check`.

Clean up:

```shell
kind delete cluster --name pf-benchmark
rm -f /tmp/kind-pf.kubeconfig
```

## Limits (v0)

- Iceberg format v2 only; Iceberg 1.7.2 and Spark 3.5.8, the versions Fusion pins.
- The REST catalog pods must not restart during a run. The fixture keeps its catalog in memory, so
  a restart loses that arm's table: modes then fail with "table missing mid-run; start a new run".
- Do not change the configuration during a run.
- A result-file writer that restarts can lose rows it had not written yet.
- The arms can drift to different set numbers; the report states how many sets each arm applied.
- Matching Fusion's Spark jobs to Runs relies on Fusion's internal job description
  (`... task id:OptimizingTaskId(processId:<run id>, ...)`, `SparkOptimizerExecutor`). If Fusion
  changes it, the Fusion rows lose their usage values.
- Resources compared (R14): `spark.driver.memory`, `spark.driver.cores`, `spark.executor.memory`,
  `spark.executor.cores`, `spark.executor.memoryOverhead`, `spark.executor.instances`, the
  `spark.dynamicAllocation.*` limits and shuffle tracking, `spark.kubernetes.executor.request.cores`
  and `.limit.cores`, and the driver pod's CPU and memory requests and limits. Values are compared
  as written: `2Gi` and `2048Mi` count as different.
- Not compared in v0: the executor ceiling (the Helm optimizer has no `maxExecutors` and is bounded
  by its parallelism; set `compaction.spark.dynamicAllocation.maxExecutors` yourself if needed) and
  executor node placement.
- On a local Kind cluster both arms share one machine, so overlapping compactions slow each other.
- The query pods run Spark in local mode inside each pod, with the same settings for both arms.
- All crons are 5-field Unix crons in UTC. Fusion evaluates its crons in the server's time zone,
  so run Fusion in UTC.

## Reference: inputs

Generate TPC-H data with `dbgen` and upload it under `input.location`:

| Object | Content |
| --- | --- |
| `lineitem.tbl` | S0: TPC-H `lineitem` at the scale factor (6,001,215 rows at SF 1) |
| `rf1/set-<k>.tbl` | Set k inserts: SF × 1,500 lineitem rows in `.tbl` format |
| `rf3/set-<k>.tbl` | Set k update keys: SF × 2,250 lines `l_orderkey\|l_linenumber`; 80 % strided base rows, 20 % from RF1 set k-1 with a fixed step (100 % base for k = 1) |

Prepare one set per ingestion firing for the whole run: 720 sets for 24 hours at 2 minutes.

## Reference: infrastructure

1. MinIO (later S3), a Kubernetes cluster (Kind locally, EKS later), and **two**
   `apache/iceberg-rest-fixture` instances, one per arm. Fusion must never see the Spark-arm catalog
   (D-6).
2. Install Fusion with the OLake-Helm chart (`helm/olake`, `fusion.enabled=true`), with UTC as its
   time zone. In `fusion.optimizer.spark.extraConfig`, add `spark.ui.retainedJobs` and
   `spark.ui.retainedStages` (for example 100000), so every Run's jobs are still listed when the
   benchmark reads them. These are not resource keys.
3. Register **only** the Fusion-arm REST catalog in Fusion, with optimizer group `spark-container`.
   Set `fusion.catalog` to its name.
4. Copy the optimizer's resources into the benchmark: every resource key of
   `fusion.optimizer.spark.extraConfig` into `compaction.spark.*`, `spark.driver.memory` also into
   `COMPACTION_DRIVER_MEMORY`, and `fusion.optimizer.resources` (default: requests `cpu: 500m`,
   `memory: 2Gi`, no limits) into `COMPACTION_CPU_REQUEST` / `COMPACTION_MEMORY_REQUEST` (see "Run it yourself", step 7;
   add limits to the manifest if Helm sets them).

## Reference: configuration

Copy `config/benchmark.properties.example` to `benchmark.properties` and fill it in.

| Key | Required | Default | Meaning |
| --- | --- | --- | --- |
| `run.id` | yes | | Names the run |
| `run.duration` | for `--run` | | Time limit of a run started with `--run`: a number and `s`, `m`, `h` or `d`, for example `3h` |
| `table.name` | no | `tpch.lineitem` | Table name in both catalogs |
| `input.location` | yes | | Prefix of the prepared inputs |
| `results.location` | yes | | `s3://<bucket>/results/<run-id>/` |
| `s3.endpoint`, `s3.path-style-access` | MinIO only | | S3 endpoint; `true` for MinIO |
| `catalog.spark.uri`, `catalog.fusion.uri` | yes | | REST catalog of each arm |
| `catalog.spark.warehouse`, `catalog.fusion.warehouse` | no | | Warehouse, if the catalog needs one |
| `ingestion.cron` | yes | | Ingestion schedule (also in the CronJobs) |
| `query.cron` | yes | | Q1 schedule of the query pods |
| `compaction.spark.cron` | yes | | Spark arm compaction schedule (also in its CronJob) |
| `fusion.minor.cron`, `fusion.major.cron`, `fusion.full.cron` | no | empty = never | Fusion Lite, Medium and Full schedules |
| `fusion.target-size-bytes` | no | `536870912` | Fusion target file size (512 MB) |
| `fusion.url`, `fusion.catalog`, `fusion.optimizer-ui-url` | Fusion arm | | Fusion API (`<fullname>-fusion-rest:1630`), catalog name, optimizer UI (`<fullname>-fusion-optimizer:4040`) |
| `fusion.kubernetes.namespace` | yes for `--check` and Spark compaction | | Helm release namespace of Fusion |
| `fusion.optimizer.deployment`, `fusion.optimizer.configmap` | no | `olake-fusion-optimizer`, `<deployment>-config` | The Helm optimizer's objects (`<fullname>-fusion-optimizer`) |
| `compaction.spark.*` | yes | | Spark settings of the Spark arm's compaction (the prefix is replaced by `spark.`): Kubernetes client mode, image, and the resource keys, which must equal the optimizer's |
| `query.spark.*` | no | `master=local[*]` | Spark settings of the query pods |
| `kubernetes.namespace` | no | `pf-benchmark` | Namespace `--stop` works in |
| `stop.timeout-seconds` | no | `10` | How long `--stop` waits for job pods that have not finished (including ones still starting) before deleting them |
| `stop.fusion-timeout-seconds` | no | `120` | How long `--stop` waits for a Fusion Run still in progress (it is closed when Fusion optimization is disabled) before recording the Fusion Runs a last time |

The pods read credentials from the environment, never from the config file:
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `FUSION_USER` and `FUSION_PASSWORD`.

```shell
kubectl create namespace pf-benchmark
kubectl -n pf-benchmark create configmap pf-benchmark-config --from-file=benchmark.properties
kubectl -n pf-benchmark create secret generic pf-benchmark-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=... \
  --from-literal=AWS_REGION=us-east-1 --from-literal=FUSION_USER=... --from-literal=FUSION_PASSWORD=...
```

## Reference: running

Each command below runs the image with `--config` pointing at the same `benchmark.properties` (for
example `kubectl run` with the ConfigMap mounted, or `java -cp 'target/lib/*:target/*.jar'
io.olake.fusion.benchmark.Main` with the credentials exported).

1. `--load --arm spark` and `--load --arm fusion`. Each logs the S0 row count (6,001,215 at SF 1).
2. `--compaction --arm fusion` once: sets `self-optimizing.enabled=true`, the Fusion crons, the
   target size and `self-optimizing.quota=1.0` on the Fusion-arm table.
3. Create the workloads. CronJobs start suspended and the query pods at 0 replicas:

   ```shell
   IMAGE=olakego/fusion-pf-benchmark:local FUSION_NAMESPACE=olake \
   INGESTION_CRON='*/2 * * * *' COMPACTION_CRON='0 * * * *' \
   COMPACTION_CPU_REQUEST=500m COMPACTION_MEMORY_REQUEST=2Gi COMPACTION_DRIVER_MEMORY=1g \
   QUERY_CPU=4 QUERY_MEMORY=8Gi \
     envsubst < tools/pf-benchmark/k8s/pf-benchmark.yaml | kubectl apply -f -
   ```

   Use the same crons as in `benchmark.properties`. Every CronJob has `concurrencyPolicy: Forbid`.
4. `--check` (from your machine, with `kubectl` pointing at the cluster): compares the Spark arm's
   resources with the Fusion optimizer's. On any difference it exits 1 and lists each key with both
   values; nothing starts. When they match, it resumes the CronJobs and scales the query pods to 1.
   Every Spark compaction repeats the check and fails without running if the optimizer changed
   (for example after a `helm upgrade`).
5. Let it run. Results grow under `results.location`.
6. Stop and download the results:

   ```shell
   java ... Main --stop --out ./results/run-1
   ```

   `--stop` deletes the CronJobs and query pods, disables Fusion optimization on the Fusion arm,
   waits up to `stop.timeout-seconds` for job pods that have not finished and deletes the rest, waits
   up to `stop.fusion-timeout-seconds` for an open Fusion Run to close and records the Fusion Runs a
   last time (it needs `FUSION_USER`, `FUSION_PASSWORD` and reachable `fusion.url` /
   `fusion.optimizer-ui-url`; otherwise it warns and goes on), merges the result files,
   writes the report, and copies `queries.csv`, `compactions.csv` and `report.txt` to `--out`. It
   exits 1 if it had to delete a job. The tables are kept.
7. Optional: `--rollback` rolls both tables back to S0 and disables Fusion optimization. Run it only
   after `--stop`, then set a new `run.id` before the next run.

### Modes and exit codes

| Mode | Does | Exit 1 when |
| --- | --- | --- |
| `--load --arm A` | Creates the table and loads S0; logs "S0 exists already" and exits 0 if S0 is there | Input or catalog error |
| `--ingestion --arm A` | Applies the next prepared set as one commit; loads S0 first only before the run has started | "no set k+1 prepared", "table missing mid-run; start a new run", commit failed after retries |
| `--check` | Compares the compaction resources; starts the CronJobs and query pods when they match | Any resource differs, or the optimizer's Deployment or ConfigMap is missing |
| `--run --out DIR` | `--check`, then waits `run.duration`, then `--stop --out DIR` | As `--check`, then as `--stop`; an invalid `run.duration` |
| `--compaction --arm spark` | Repeats the resource check, then `rewrite_data_files` with Iceberg defaults on Spark in Kubernetes client mode; adds a row to `compactions-spark.csv` | The resources differ or the driver JVM's `-Xmx` is not `compaction.spark.driver.memory` (no row), the rewrite failed (a `FAILED` row), or S0 missing |
| `--compaction --arm fusion` | Sets the Fusion-arm properties once | S0 missing |
| `--query --arm A` | Long-lived: Q1 at every `query.cron` firing; the Fusion pod also records Fusion's Runs | S0 missing at start (Kubernetes restarts the pod) |
| `--stop --out DIR` | Ends the run, hands over the results | A job had to be deleted, or a kubectl or storage error |
| `--rollback` | Both arms back to S0 | A table or its S0 is missing |

Any invalid or missing configuration key, or missing credentials, makes every mode exit 1 with a
message naming the problem.

## Reference: results

| File | One row per | Columns |
| --- | --- | --- |
| `queries.csv` | Q1 run per arm | `arm`, `time` (start, ISO-8601 UTC), `runtime` (ms; empty if it failed), `compaction_time` (ms: sum of that arm's compaction runs that ended before `time`, any status), `warm` (`false` for the first query after a query pod starts), `error` |
| `compactions.csv` | Compaction run per arm | `arm`, `start_time`, `end_time` (ISO-8601 UTC), `status` (Spark: `SUCCESS`, `FAILED`; Fusion: `SUCCESS`, `FAILED`, `CLOSED`, `CANCELED`, `KILLED`), `executors_used`, `memory_used` (bytes: per-executor peak execution memory, summed), `cores_used` (most tasks running at once); empty when the metrics could not be read |
| `report.txt` | Run | Sets applied per arm, jobs deleted at stop, the configuration |

During the run, the rows are in `queries-spark.csv`, `queries-fusion.csv`, `compactions-spark.csv`
and `compactions-fusion.csv`, each with one writer. `--stop` merges them.

## Troubleshooting

- **Helm install hangs on the NFS server pod in Kind:** the chart's default log storage is NFS
  (`global.logFileStorageMode: nfs`), which needs privileged pods. Check
  `kubectl -n olake describe pod` for the NFS server; switch the chart to S3 log storage if Kind
  cannot run it.
- **`--check` reports differences you did not expect:** compare
  `kubectl -n olake get cm olake-fusion-optimizer-config -o jsonpath='{.data.spark-defaults\.conf}'`
  and the optimizer Deployment's resources with `compaction.spark.*` and the `compaction-spark`
  CronJob; values are compared as written.

- **A Fusion Run has no usage values:** the optimizer UI was unreachable, or its jobs had already
  dropped out of `spark.ui.retainedStages`. Raise the setting.
- **No Fusion rows at all:** check that the Fusion crons are valid (Fusion ignores a cron it cannot
  parse), that the optimizer is running, and that `FUSION_USER` and `FUSION_PASSWORD` are right.
- **Ingestion jobs keep failing:** `kubectl -n pf-benchmark get jobs`; failed Jobs are kept
  (`failedJobsHistoryLimit: 10`). Read their pod logs.

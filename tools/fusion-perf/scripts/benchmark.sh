#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modified by Datazip Inc. in 2026

# The query runtime benchmark, Fusion against Spark: the same TPC-H lineitem CDC on two tables,
# one compacted by Fusion, one by Spark's rewrite_data_files, with TPC-H Q1 timed on both. For
# reproducing benchmarks locally; not run in CI. See tools/fusion-perf/benchmark/README.md.
#
#   benchmark.sh prepare [--sf N] [--sets N] [--cdc-share S] [--pin FILE]
#       Starts the stack, generates TPC-H with the pinned dbgen and writes S0 and N CDC sets
#       (default SF 50, 90 sets); --cdc-share: the share of dbgen's refresh volume per set, in
#       (0, 1] (default: cdc.share of config/benchmark.properties)
#   benchmark.sh run --out DIR [options]
#       Starts the stack (if not up), runs both arms until the sets run out, writes the results to
#       DIR/result/pf-bm/<YYYY-MM-DD>-<n>/ and their graph, report.html (plot.py)
#         --arm FUSION|SPARK          only one arm (default: both, at the same time)
#         --minor-cron C, --major-cron C, --full-cron C
#                                     Fusion's Lite, Medium and Full crons (default: those of
#                                     config/benchmark.properties)
#         --spark-cron C              the Spark arm's rewrite_data_files cron (default: that of
#                                     config/benchmark.properties)
#         --parallelism P             Fusion's optimizer threads and, on both arms, the most
#                                     executors (default 3)
#         --executor-memory M         both arms' executor memory (default 8g)
#         --set key=value             any other setting of config/benchmark.properties
#   benchmark.sh down [--all]
#       Removes the stack; MinIO and the REST catalog keep S0 and the sets unless --all
#
# Needs Docker and JDK 17; prepare also make and a C compiler. Builds fusion:test, fusion-spark:test
# and fusion-spark-connect:test when they are missing.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PERF_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_DIR="$(cd "$PERF_DIR/../.." && pwd)"
STACK="$REPO_DIR/integration-tests/scripts/stack.sh"
IT_COMPOSE="$REPO_DIR/integration-tests/docker/docker-compose.yml"
BM_COMPOSE="$PERF_DIR/benchmark/docker-compose.yml"
KIND_NODE=fusion-test-cluster-control-plane
KUBECTL=(docker exec -i "$KIND_NODE" kubectl --kubeconfig /etc/kubernetes/admin.conf)
WORK="$PERF_DIR/target/benchmark"
# what the last prepare wrote (sf, sets, cdc.share); run copies it into the run's directory
PREPARED="$WORK/prepared.properties"
PIN="${DBGEN_PIN:-$SCRIPT_DIR/tpch-dbgen.pin}"
PARALLELISM=3
EXECUTOR_MEMORY=8g

die() { echo "benchmark.sh: $*" >&2; exit 2; }

# shellcheck source=dbgen.sh
source "$SCRIPT_DIR/dbgen.sh"

images() {
  if ! docker image inspect fusion:test fusion-spark:test >/dev/null 2>&1; then
    "$REPO_DIR/integration-tests/scripts/build.sh" artifacts
    "$REPO_DIR/integration-tests/scripts/build.sh" images
  fi
  docker compose -f "$IT_COMPOSE" build spark-connect
}

# The core stack, the benchmark's services and the Spark arm's driver; the core stack is left as
# it is when Fusion is already up.
up() {
  images
  if ! docker container inspect fusion-test-ams >/dev/null 2>&1; then
    TEST_OPTIMIZER_PARALLELISM="$PARALLELISM" "$STACK" up --core
  elif [[ "$(docker inspect -f '{{.State.Status}}' fusion-test-ams)" != "running" ]]; then
    # stopped, for example by a reboot: its database already has the group and the catalogs, so
    # the bootstrap is not run again
    docker start fusion-test-postgres fusion-test-minio fusion-test-ams
    echo "Waiting for Fusion..."
    for _ in $(seq 1 60); do
      curl -sf "http://localhost:${TEST_FUSION_PORT:-11630}/api/ams/v1/versionInfo" >/dev/null && break
      sleep 5
    done
  fi
  # the REST catalog's Postgres driver, from the perf module's classpath (classpath runs first)
  BM_REST_JDBC_JAR="$(tr ":" "\n" <<< "$CLASSPATH_VALUE" | grep "/postgresql-[0-9.]*\.jar$" | head -1)"
  [[ -n "$BM_REST_JDBC_JAR" ]] || die "no postgresql jar on the perf module's classpath"
  export BM_REST_JDBC_JAR
  docker compose -f "$BM_COMPOSE" up -d
  local node
  for node in $(docker ps --filter "label=io.x-k8s.kind.cluster=fusion-test-cluster" --format "{{.Names}}"); do
    echo "Loading fusion-spark-connect:test into $node"
    docker save fusion-spark-connect:test | docker exec -i "$node" ctr --namespace=k8s.io images import -
  done
  sed -e "s/__PARALLELISM__/$PARALLELISM/" -e "s/__EXECUTOR_MEMORY__/$EXECUTOR_MEMORY/" \
    "$PERF_DIR/benchmark/spark-arm.yaml" | "${KUBECTL[@]}" apply -f -
  # a changed setting must reach the driver
  "${KUBECTL[@]}" -n spark-arm rollout restart deployment/spark-arm
  "${KUBECTL[@]}" -n spark-arm rollout status deployment/spark-arm --timeout=300s
  echo "Waiting for the REST catalog..."
  for _ in $(seq 1 60); do
    curl -sf "http://localhost:${BM_REST_PORT:-18181}/v1/config" >/dev/null && return 0
    sleep 2
  done
  die "the REST catalog did not come up"
}

# The perf module and its classpath, built offline when possible.
classpath() {
  (cd "$REPO_DIR" && ./mvnw -B -q -Pfusion-perf,skip-dashboard-build -Drat.skip=true -DskipTests \
    -pl tools/fusion-perf package dependency:build-classpath \
    -Dmdep.outputFile=target/classpath.txt) >&2
  echo "$PERF_DIR/target/classes:$(cat "$PERF_DIR/target/classpath.txt")"
}

# exec_bench=1: replace the calling (sub)shell with the JVM.
bench() {
  ${exec_bench:+exec} java --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
    -cp "$CLASSPATH_VALUE" io.olake.fusion.perf.benchmark.Main \
    --config "$PERF_DIR/config/benchmark.properties" "$@"
}

# The stack's, the Spark arm's and the benchmark services' logs, into $RUN_DIR/logs.
collect_logs() {
  "$STACK" logs "$RUN_DIR/logs/stack" || true
  mkdir -p "$RUN_DIR/logs/spark-arm"
  for pod in $("${KUBECTL[@]}" -n spark-arm get pods -o name 2>/dev/null); do
    "${KUBECTL[@]}" -n spark-arm logs "${pod#pod/}" --all-containers \
      > "$RUN_DIR/logs/spark-arm/${pod#pod/}.log" 2>&1 || true
  done
  docker compose -f "$BM_COMPOSE" logs --no-color > "$RUN_DIR/logs/benchmark-services.log" 2>&1 || true
  echo "Results in $RUN_DIR"
}

# Ctrl+C or kill: stop the benchmark, then collect the logs as a finished run does.
stop_run() {
  echo "Stopping the benchmark"
  kill "$BENCH_PID" 2>/dev/null || true
  wait "$BENCH_PID" 2>/dev/null || true
  collect_logs
  exit 130
}

prepare() {
  local sf=50 sets=90 share
  share="$(sed -n 's/^cdc\.share=//p' "$PERF_DIR/config/benchmark.properties")"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --sf) sf="$2"; shift 2 ;;
      --sets) sets="$2"; shift 2 ;;
      --cdc-share) share="$2"; shift 2 ;;
      --pin) PIN="$2"; shift 2 ;;
      *) die "unknown argument: $1" ;;
    esac
  done
  mkdir -p "$WORK"
  rm -f "$PREPARED"
  fetch_and_build_generator
  local out="$WORK/generated"
  rm -rf "$out"
  mkdir -p "$out"
  cp "$DBGEN_HOME/dists.dss" "$out/"
  # S0, then the update sets (lineitem.tbl.u<k>, among others)
  (cd "$out" && "$DBGEN_HOME/dbgen" -f -s "$sf" -T L && "$DBGEN_HOME/dbgen" -f -s "$sf" -U "$sets")
  CLASSPATH_VALUE="$(classpath)"
  up
  bench prepare --dbgen-dir "$out" --sf "$sf" --sets "$sets" "cdc.share=$share"
  printf 'sf=%s\nsets=%s\ncdc.share=%s\n' "$sf" "$sets" "$share" > "$PREPARED"
}

run() {
  local out="" arms="FUSION,SPARK" overrides=()
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --out) out="$2"; shift 2 ;;
      --arm) arms="$2"; shift 2 ;;
      --minor-cron) overrides+=("fusion.minor.cron=$2"); shift 2 ;;
      --major-cron) overrides+=("fusion.major.cron=$2"); shift 2 ;;
      --full-cron) overrides+=("fusion.full.cron=$2"); shift 2 ;;
      --spark-cron) overrides+=("compaction.spark.cron=$2"); shift 2 ;;
      --parallelism) PARALLELISM="$2"; shift 2 ;;
      --executor-memory) EXECUTOR_MEMORY="$2"; shift 2 ;;
      --set) overrides+=("$2"); shift 2 ;;
      *) die "unknown argument: $1" ;;
    esac
  done
  [[ -n "$out" ]] || die "--out DIR is required"
  overrides+=("parallelism=$PARALLELISM" "fusion.executor-memory=$EXECUTOR_MEMORY")

  local base day n
  base="$out/result/pf-bm"
  day="$(date -u +%Y-%m-%d)"
  n=1
  while [[ -e "$base/$day-$n" ]]; do n=$((n + 1)); done
  RUN_DIR="$base/$day-$n"
  mkdir -p "$RUN_DIR/logs"
  echo "Results in $RUN_DIR"

  CLASSPATH_VALUE="$(classpath)"
  up 2>&1 | tee "$RUN_DIR/logs/stack-up.log"
  local status=0
  # In the background, so the trap runs as soon as a signal comes: bash runs a trap only after
  # the foreground command ends. exec makes $! the JVM itself, not a subshell or tee.
  (exec_bench=1 bench "${overrides[@]}" run --run-dir "$RUN_DIR" --arms "$arms") \
    > >(tee "$RUN_DIR/logs/benchmark.log") 2>&1 &
  BENCH_PID=$!
  trap stop_run INT TERM
  wait "$BENCH_PID" || status=$?
  trap - INT TERM
  collect_logs
  [[ -f "$PREPARED" ]] && cp "$PREPARED" "$RUN_DIR/"
  python3 "$SCRIPT_DIR/plot.py" "$RUN_DIR" || echo "benchmark.sh: plot.py failed; rerun it on $RUN_DIR" >&2
  return $status
}

down() {
  if [[ "${1:-}" == "--all" ]]; then
    docker compose -f "$BM_COMPOSE" down -v
    "$STACK" down
  else
    docker compose -f "$BM_COMPOSE" down
    "$STACK" down --keep-storage
  fi
}

case "${1:-}" in
  prepare) shift; prepare "$@" ;;
  run) shift; run "$@" ;;
  down) shift; down "$@" ;;
  *) echo "usage: $0 prepare [--sf N] [--sets N] [--cdc-share S] | run --out DIR [options] | down [--all]" >&2; exit 2 ;;
esac

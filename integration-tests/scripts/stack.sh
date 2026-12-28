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

# The test stack: Fusion, its Postgres and MinIO, the Spark optimizer on Kind, and what a user
# brings (a source Postgres for OLake, a Spark Connect query engine, a Hive Metastore).
#
#   stack.sh up            Render the config, start everything, wait until it is usable
#   stack.sh up --core     Only Fusion, its Postgres and MinIO, and the Spark optimizer on Kind
#                          (the performance test, tools/fusion-perf); no Hive catalog
#   stack.sh up --core --spark-connect
#                          The same plus the Spark Connect query engine, without the Hive
#                          Metastore (the performance test's Q1); its driver memory is
#                          $TEST_SPARK_CONNECT_MEMORY (default 1g)
#   stack.sh down          Remove the containers, volumes, Kind cluster and network
#   stack.sh down --keep-storage
#                          The same, but keep the volumes, so MinIO's data (a perf dataset)
#                          survives for the next `up`
#   stack.sh logs [dir]    Collect container and Spark pod logs into dir (default: logs)
#   stack.sh pull          Pull every third-party image the stack needs, skipping those present
#   stack.sh save <file>   docker save those images into <file>, for CI to cache
#
# Expects fusion:test and fusion-spark:test to exist (scripts/build.sh images).
#
# STACK selects how Fusion and its optimizer are deployed; everything else is the same compose
# services in both:
#   docker (default)  Fusion as a compose container, as in OLake-UI's docker-compose; the optimizer
#                     is the Deployment of docker/spark-optimizer.yaml.
#   helm              Fusion and the optimizer Deployment rendered from the latest OLake-Helm chart
#                     (or HELM_CHART_VERSION, when set) into the Kind cluster, namespace fusion;
#                     only the chart's Fusion templates, with docker/helm/values.it.yaml.

set -uo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_DIR="$(cd "$TESTS_DIR/.." && pwd)"
COMPOSE_FILE="$TESTS_DIR/docker/docker-compose.yml"
CLUSTER=fusion-test-cluster
NETWORK=fusion-test-net
INIT=fusion-test-init
AMS=fusion-test-ams
YQ_IMAGE="${YQ_IMAGE:-mikefarah/yq:4}"
HELM_IMAGE="${HELM_IMAGE:-alpine/helm:3.22.2}"
MC_IMAGE="${MC_IMAGE:-olakego/mc:RELEASE.2025-04-03T17-07-56Z}"
CURL_IMAGE="${CURL_IMAGE:-curlimages/curl:8.10.1}"
STACK="${STACK:-docker}"
HELM_CHART_REPO="${HELM_CHART_REPO:-https://datazip-inc.github.io/olake-helm}"
# Empty: the chart's latest release, so the tests follow what a Helm install gets today.
HELM_CHART_VERSION="${HELM_CHART_VERSION:-}"
# The release name: the chart's resources are olake-fusion, olake-fusion-optimizer, ...
HELM_RELEASE=olake
HELM_NAMESPACE=fusion
# The chart's Fusion templates. Rendering only these leaves out OLake-UI, its worker, Temporal and
# their post-install hook, none of which Fusion needs.
HELM_TEMPLATES=(
  templates/external-postgresql-secret.yaml
  templates/fusion/configmap.yaml
  templates/fusion/deployment.yaml
  templates/fusion/optimizer-configmap.yaml
  templates/fusion/optimizer.yaml
  templates/fusion/rbac.yaml
  templates/fusion/secret.yaml
  templates/fusion/service.yaml
  templates/fusion/serviceaccount.yaml
)
IMAGE_LIST="${IMAGE_LIST:-$TESTS_DIR/docker/images.txt}"

export TEST_LOG_DIR="${TEST_LOG_DIR:-/tmp/fusion-test-logs}"
SPARK_CONNECT_PORT="${TEST_SPARK_CONNECT_PORT:-15002}"

compose() { docker compose -f "$COMPOSE_FILE" "$@"; }

kubectl() {
  docker exec -i "$CLUSTER-control-plane" kubectl --kubeconfig /etc/kubernetes/admin.conf "$@"
}

case "$STACK" in
  docker) export COMPOSE_PROFILES=docker ;;
  helm) export KIND_CONFIG=./helm/kind-config.yaml ;;
  *) echo "STACK must be docker or helm, got: $STACK" >&2; exit 2 ;;
esac

# The third-party images of docker/images.txt, comments and blank lines dropped.
listed_images() { grep -vE '^[[:space:]]*(#|$)' "$IMAGE_LIST"; }

# Pulls what is missing. The OLake source image comes from $OLAKE_IMAGE rather than the list,
# because the caller may override it; its default tag is floating, so it is pulled every run
# instead of being frozen into the cache.
pull() {
  local image
  for image in $(listed_images) "${OLAKE_IMAGE:-olakego/source-postgres:latest}"; do
    if docker image inspect "$image" >/dev/null 2>&1; then
      echo "present: $image"
    else
      echo "pulling: $image"
      docker pull -q "$image" || return 1
    fi
  done
}

# Saves the listed images, and only those: what this repo builds changes every commit, and the
# OLake image is deliberately left out (see pull).
save() {
  local file="${1:?usage: stack.sh save <file>}"
  # shellcheck disable=SC2046
  docker save -o "$file" $(listed_images)
  echo "Saved $(listed_images | wc -l | tr -d ' ') images to $file ($(du -h "$file" | cut -f1))"
}

# Renders build/config.yaml, the config.yaml the Fusion container starts with: the shipped AMS
# config with docker/fusion-config.overlay.yaml merged over it. The overlay holds only what the
# test stack needs (database URL, exposed host, the sparkContainer pointing at fusion-spark:test
# and the Kind cluster, short refresh intervals). Merging instead of committing a full copy keeps
# the tests on the shipped defaults for every other key, so a change to the product config is
# tested without editing the tests. yq runs in a container so no local install is needed.
config() {
  mkdir -p "$TESTS_DIR/build"
  docker run --rm -v "$REPO_DIR:/work:ro" -w /work "$YQ_IMAGE" eval-all \
    'select(fileIndex == 0) * select(fileIndex == 1)' \
    dist/src/main/fusion-bin/conf/config.yaml \
    integration-tests/docker/fusion-config.overlay.yaml \
    > "$TESTS_DIR/build/config.yaml"
  echo "Rendered $TESTS_DIR/build/config.yaml"
  optimizer
}

# Renders build/spark-optimizer.yaml, the optimizer Deployment kind-load-image applies:
# docker/spark-optimizer.yaml as it is, or with $TEST_SPARK_OPTIMIZER_PROPERTIES applied, a YAML
# file relative to the repository root (the performance test's settings) with optional keys:
#   parallelism  the optimizer's -p
#   labels       added to the pod's labels
#   conf         Spark settings, added as --conf before the job jar; spark-submit keeps the last
#                value of a key, so they override the file's
optimizer() {
  local expression='.'
  if [[ -n "${TEST_SPARK_OPTIMIZER_PROPERTIES:-}" ]]; then
    expression='load(strenv(SETTINGS)) as $p
      | ([($p.conf // {}) | to_entries | .[] | ["--conf", .key + "=" + (.value | tostring)]] | flatten) as $conf
      | (select(.kind == "Deployment") | .spec.template.metadata.labels) *= ($p.labels // {})
      | (select(.kind == "Deployment") | .spec.template.spec.containers[0].args) |= (
          (to_entries | map(select(.value | test("^local://"))) | .[0].key) as $jar
          | .[:$jar] + $conf + .[$jar:])
      | (select(.kind == "Deployment" and $p.parallelism != null) | .spec.template.spec.containers[0].args) |= (
          (to_entries | map(select(.value == "-p")) | .[0].key + 1) as $i
          | .[$i] = ($p.parallelism | tostring))'
  fi
  docker run --rm -v "$REPO_DIR:/work:ro" -w /work -e SETTINGS="${TEST_SPARK_OPTIMIZER_PROPERTIES:-}" \
    "$YQ_IMAGE" eval "$expression" integration-tests/docker/spark-optimizer.yaml \
    > "$TESTS_DIR/build/spark-optimizer.yaml"
  echo "Rendered $TESTS_DIR/build/spark-optimizer.yaml"
}

up() {
  case "$STACK" in
    docker) up_docker "$@" ;;
    helm)
      if [[ $# -gt 0 ]]; then
        echo "STACK=helm takes no options: $*" >&2
        exit 2
      fi
      up_helm
      ;;
  esac
}

up_docker() {
  set -e
  local core=0 spark_connect=0 arg
  for arg in "$@"; do
    case "$arg" in
      --core) core=1 ;;
      --spark-connect) spark_connect=1 ;;
      *) echo "usage: $0 up [--core [--spark-connect]]" >&2; exit 2 ;;
    esac
  done
  if [[ $spark_connect -eq 1 && $core -eq 0 ]]; then
    echo "--spark-connect goes with --core: the full stack always starts Spark Connect" >&2
    exit 2
  fi
  config
  mkdir -p "$TEST_LOG_DIR/compaction"

  if [[ $core -eq 1 ]]; then
    # fusion pulls in postgres, minio (through mc), kind-setup and spark-copy; fusion-init normally
    # also waits for the Hive Metastore, so it starts without its dependencies once the optimizer
    # image is in Kind. source-postgres and hive-metastore never start, and spark-connect only
    # with --spark-connect (idle while compactions run), so they take no CPU from the measured
    # runs.
    compose up -d fusion kind-load-image
    local loaded
    loaded="$(docker wait fusion-test-kind-load-image)"
    if [[ "$loaded" != "0" ]]; then
      compose logs kind-setup kind-load-image || true
      echo "kind-load-image failed: exit $loaded" >&2
      exit 1
    fi
    SKIP_HIVE_CATALOG=true compose up -d --no-deps fusion-init
    if [[ $spark_connect -eq 1 ]]; then
      # Its olake_hive catalog is loaded only when used, so it starts without the metastore.
      compose build spark-connect
      compose up -d --no-deps spark-connect
    fi
    wait_for_init
    if [[ $spark_connect -eq 1 ]]; then
      wait_spark_connect
    fi
    echo "Core stack is up."
    return 0
  fi

  # spark-connect and hive-metastore are the images compose builds itself (Spark with the Iceberg
  # runtime OLake writes with, and the Hive Metastore with its S3A jars). `up` builds an image
  # only when it is missing, so an edited Dockerfile, spark-defaults.conf or hive-site.xml would
  # silently keep the old image; building first picks up the change (cached layers make this a
  # no-op otherwise).
  compose build spark-connect hive-metastore
  compose up -d
  wait_for_init
  wait_spark_connect
  echo "Stack is up."
}

wait_spark_connect() {
  echo "Waiting for Spark Connect on port $SPARK_CONNECT_PORT..."
  for _ in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$SPARK_CONNECT_PORT") 2>/dev/null; then
      return 0
    fi
    sleep 2
  done
  compose logs spark-connect || true
  echo "Spark Connect did not open port $SPARK_CONNECT_PORT." >&2
  exit 1
}

# Waits until fusion-init has created the catalogs.
wait_for_init() {
  echo "Waiting for $INIT to finish..."
  local state="missing -1" ams
  for _ in $(seq 1 360); do
    state="$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$INIT" 2>/dev/null || echo 'missing -1')"
    case "$state" in
      "exited 0")
        docker logs "$INIT"
        break
        ;;
      exited*)
        docker logs "$INIT" || true
        compose logs kind-setup kind-load-image fusion || true
        echo "$INIT failed: $state" >&2
        exit 1
        ;;
    esac
    # fusion-init only waits for Fusion to start, so a crashed AMS would otherwise cost
    # fusion-init's whole wait before anything fails.
    ams="$(docker inspect -f '{{.State.Status}}' "$AMS" 2>/dev/null || echo missing)"
    if [[ "$ams" == "exited" || "$ams" == "dead" ]]; then
      compose logs fusion || true
      echo "Fusion AMS container stopped: $ams" >&2
      exit 1
    fi
    sleep 5
  done
  if [[ "$state" != "exited 0" ]]; then
    compose logs || true
    echo "Timed out waiting for $INIT." >&2
    exit 1
  fi
}

# Waits until the one-shot compose service $1 has exited 0.
wait_done() {
  local service="$1" state="missing -1"
  echo "Waiting for $service..."
  for _ in $(seq 1 360); do
    state="$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "fusion-test-$service" 2>/dev/null || echo 'missing -1')"
    case "$state" in
      "exited 0") return 0 ;;
      exited*)
        compose logs "$service" || true
        echo "$service failed: $state" >&2
        exit 1
        ;;
    esac
    sleep 5
  done
  compose logs "$service" || true
  echo "Timed out waiting for $service." >&2
  exit 1
}

# The Helm stack: the compose services without Fusion, then Fusion and its optimizer from the
# chart, then the same bootstrap.sh as the Docker stack.
up_helm() {
  set -e
  mkdir -p "$TEST_LOG_DIR/compaction" "$TESTS_DIR/build"
  compose build spark-connect hive-metastore
  compose up -d
  wait_done kind-setup
  wait_done mc

  # Fusion's database, before the chart is applied. Chart 0.0.38 and older create it only for their
  # own Postgres; newer ones also create it with an init container, which then finds it present.
  echo "Creating the fusion database..."
  for _ in $(seq 1 60); do
    docker exec fusion-test-postgres pg_isready -U iceberg -d iceberg >/dev/null 2>&1 && break
    sleep 2
  done
  if ! docker exec fusion-test-postgres psql -U iceberg -d iceberg -tAc \
    "SELECT 1 FROM pg_database WHERE datname = 'fusion'" | grep -q 1; then
    docker exec fusion-test-postgres createdb -U iceberg fusion
  fi

  # The images under test, under the repository names the values give the chart.
  local image node
  for image in fusion fusion-spark; do
    docker tag "$image:test" "olakego/$image:it-test"
    for node in $(docker ps --filter "label=io.x-k8s.kind.cluster=$CLUSTER" --format '{{.Names}}'); do
      echo "Importing olakego/$image:it-test into $node"
      docker save "olakego/$image:it-test" | docker exec -i "$node" ctr --namespace=k8s.io images import -
    done
  done

  helm_render > "$TESTS_DIR/build/fusion-helm.yaml"
  echo "Rendered $TESTS_DIR/build/fusion-helm.yaml"
  kubectl create namespace "$HELM_NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "$HELM_NAMESPACE" create secret generic fusion-it-s3 \
    --from-literal=OLAKE_S3_ACCESS_KEY_ID=admin --from-literal=OLAKE_S3_SECRET_ACCESS_KEY=password \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "$HELM_NAMESPACE" apply -f - < "$TESTS_DIR/build/fusion-helm.yaml"
  kubectl apply -f - < "$TESTS_DIR/docker/helm/fusion-nodeport.yaml"
  local deployment
  for deployment in "$HELM_RELEASE-fusion" "$HELM_RELEASE-fusion-optimizer"; do
    if ! kubectl -n "$HELM_NAMESPACE" rollout status "deployment/$deployment" --timeout=600s; then
      kubectl -n "$HELM_NAMESPACE" get pods -o wide || true
      kubectl -n "$HELM_NAMESPACE" describe pods || true
      kubectl -n "$HELM_NAMESPACE" logs "deployment/$deployment" --all-containers --tail=200 || true
      echo "$deployment did not become ready." >&2
      exit 1
    fi
  done

  # Catalogs, as on the Docker stack. The node port is reachable on the compose network through
  # the Kind node, which kind-setup attached to it.
  echo "Bootstrapping Fusion..."
  docker run --rm --network "$NETWORK" \
    -e API="http://$CLUSTER-control-plane:31630/api/ams/v1" \
    -v "$TESTS_DIR/docker/bootstrap.sh:/bootstrap.sh:ro" \
    --entrypoint /bin/sh "$CURL_IMAGE" /bootstrap.sh

  wait_spark_connect
  echo "Stack is up."
}

# Renders the chart's Fusion templates with docker/helm/values.it.yaml. helm runs in a container,
# so no local install is needed; the chart is fetched from its repository, latest release unless
# HELM_CHART_VERSION is set.
helm_render() {
  local args=(template "$HELM_RELEASE" olake --repo "$HELM_CHART_REPO"
    --namespace "$HELM_NAMESPACE" -f /values/values.it.yaml)
  if [[ -n "$HELM_CHART_VERSION" ]]; then
    args+=(--version "$HELM_CHART_VERSION")
  fi
  local template
  for template in "${HELM_TEMPLATES[@]}"; do
    args+=(--show-only "$template")
  done
  docker run --rm -v "$TESTS_DIR/docker/helm:/values:ro" "$HELM_IMAGE" "${args[@]}"
}

# Removes everything, including the Kind cluster that kind-setup created through the host
# Docker socket and so is not compose's to remove.
down() {
  # Every profile, so a switch of STACK between runs still removes the other stack's containers.
  if [[ "${1:-}" == "--keep-storage" ]]; then
    compose --profile docker down --remove-orphans
  else
    compose --profile docker down -v --remove-orphans
  fi
  local nodes
  nodes="$(docker ps -aq --filter "label=io.x-k8s.kind.cluster=$CLUSTER")"
  if [[ -n "$nodes" ]]; then
    # -v: each Kind node keeps its /var (containerd's images, several GB) in an anonymous volume,
    # which would otherwise be left behind by every stack cycle. --keep-storage keeps compose's
    # named volumes only; the cluster is created anew on every `up`.
    docker rm -fv $nodes
  fi
  docker network rm "$NETWORK" 2>/dev/null || true
}

logs() {
  local out="${1:-logs}"
  mkdir -p "$out/pods"
  compose logs --no-color > "$out/compose.log" 2>&1
  local namespace=spark
  [[ "$STACK" == helm ]] && namespace="$HELM_NAMESPACE"
  kubectl -n "$namespace" get pods -o wide > "$out/pods/pods.txt" 2>&1
  for pod in $(kubectl -n "$namespace" get pods -o name 2>/dev/null); do
    kubectl -n "$namespace" logs "${pod#pod/}" --all-containers > "$out/pods/${pod#pod/}.log" 2>&1
  done
  if [[ "$STACK" == helm ]]; then
    logs_helm "$out"
    return 0
  fi
  if [[ -d "$TEST_LOG_DIR" ]]; then
    cp -r "$TEST_LOG_DIR" "$out/optimization-logs" 2>/dev/null
  fi
  # AMS and the Hive Metastore log to files, not to the console, so compose.log has neither:
  # AMS's ams-*.log holds its planning and commit errors, the metastore's hive.log its lock and
  # alter_table calls. docker cp works on a stopped container too.
  docker cp fusion-test-ams:/usr/local/fusion/logs "$out/ams" >/dev/null 2>&1 || true
  docker cp fusion-test-hive-metastore:/tmp/hive "$out/hive-metastore" >/dev/null 2>&1 || true
  return 0
}

# Fusion's own logs on the Helm stack: its log files and the run logs it still stages in the pod,
# and the run logs it uploaded to MinIO (S3 mode).
logs_helm() {
  local out="$1" pod
  pod="$(kubectl -n "$HELM_NAMESPACE" get pods -l "app.kubernetes.io/component=fusion" -o name 2>/dev/null | head -1)"
  if [[ -n "$pod" ]]; then
    mkdir -p "$out/ams" "$out/optimization-logs"
    kubectl -n "$HELM_NAMESPACE" exec "${pod#pod/}" -- tar -C /usr/local/fusion/logs -cf - . 2>/dev/null \
      | tar -C "$out/ams" -xf - 2>/dev/null || true
    kubectl -n "$HELM_NAMESPACE" exec "${pod#pod/}" -- tar -C /data/fusion-logs -cf - . 2>/dev/null \
      | tar -C "$out/optimization-logs" -xf - 2>/dev/null || true
  fi
  mkdir -p "$out/s3-logs"
  docker run --rm --network "$NETWORK" -v "$(cd "$out" && pwd)/s3-logs:/out" --entrypoint /bin/sh "$MC_IMAGE" -c \
    'mc alias set minio http://minio:9000 admin password >/dev/null && mc mirror --quiet minio/warehouse/fusion-it /out' \
    >/dev/null 2>&1 || true
  docker cp fusion-test-hive-metastore:/tmp/hive "$out/hive-metastore" >/dev/null 2>&1 || true
}

case "${1:-}" in
  up) shift; up "$@" ;;
  down) down "${2:-}" ;;
  logs) logs "${2:-}" ;;
  pull) pull ;;
  save) save "${2:-}" ;;
  *) echo "usage: $0 up [--core [--spark-connect]]|down [--keep-storage]|logs [dir]|pull|save <file>" >&2; exit 2 ;;
esac

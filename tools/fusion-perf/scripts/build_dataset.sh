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

# Builds a dataset for the compaction performance regression test, by hand; not part of CI or of
# the perf tool. It writes an Iceberg table straight to its destination:
#   1. generate:  TPC-H lineitem (S0) and update sets with the pinned generator (tpch-dbgen.pin.example)
#   2. prepare:   prepare_inputs.py cuts them into CDC sets (RF1 inserts, RF3 update keys)
#   3. load:      BuildDataset.java appends S0
#   4. ingest:    BuildDataset.java commits sets 1..n, RF3 as equality deletes plus the updated rows,
#                 and stops after set n (Sn)
# At the end it prints the repository variables to set for CI:
#   PERF_DATASET_METADATA     the table's metadata file at Sn
#   PERF_DATASET_SNAPSHOT_ID  Sn
#
#   build_dataset.sh --location s3://<bucket>/datasets/<id>/ [options]
#     --sf N             TPC-H scale factor (default 10)
#     --sets N           CDC sets after S0 (default 20)
#     --rf1-share X      share of RF1 inserts in a set, the rest RF3 updates (default 0.4)
#     --region R         S3 region (default $AWS_REGION, else us-east-1)
#     --s3-endpoint URL  S3-compatible endpoint, for example MinIO http://localhost:19000
#                        (default: AWS S3)
#     --pin FILE         generator pin (default $DBGEN_PIN, else scripts/tpch-dbgen.pin)
#     --synthetic        small synthetic data instead of the generator (a smoke run; no pin)
#     --work DIR         working directory (default tools/fusion-perf/target/dataset-build)
#
# Credentials come from the AWS default chain (AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, a
# profile, ...) and need write and list on the destination. The destination must be empty: use a
# new <id> for every build. Needs JDK 17, python3 and, for the generator, make and a C compiler. The
# Java classpath is the perf module's dependencies (built once with Maven into the work directory;
# set CLASSPATH_FILE to use another file).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../../.." && pwd)"

LOCATION=""
SF=10
SETS=20
RF1_SHARE=0.4
REGION="${AWS_REGION:-us-east-1}"
S3_ENDPOINT=""
PIN="${DBGEN_PIN:-$SCRIPT_DIR/tpch-dbgen.pin}"
SYNTHETIC=0
WORK="$REPO_DIR/tools/fusion-perf/target/dataset-build"

die() { echo "build_dataset.sh: $*" >&2; exit 2; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --location) LOCATION="$2"; shift 2 ;;
    --sf) SF="$2"; shift 2 ;;
    --sets) SETS="$2"; shift 2 ;;
    --rf1-share) RF1_SHARE="$2"; shift 2 ;;
    --region) REGION="$2"; shift 2 ;;
    --s3-endpoint) S3_ENDPOINT="$2"; shift 2 ;;
    --pin) PIN="$2"; shift 2 ;;
    --synthetic) SYNTHETIC=1; shift ;;
    --work) WORK="$2"; shift 2 ;;
    *) die "unknown argument: $1 (see the header of $0)" ;;
  esac
done
[[ -n "$LOCATION" ]] || die "--location s3://<bucket>/datasets/<id>/ is required"
[[ "$LOCATION" == s3://* ]] || die "--location must be an s3:// URI"

# One KEY=VALUE line of the pin; surrounding quotes are dropped. The pin is read, not sourced.
pin_value() {
  local line
  line="$(grep -E "^[[:space:]]*$1=" "$PIN" | tail -n 1 || true)"
  line="${line#*=}"
  line="${line%\"}"; line="${line#\"}"
  printf '%s' "$line"
}

# Copies, unzips or clones the pinned generator into $WORK/generator and builds dbgen there.
# Sets DBGEN_HOME (the directory with dbgen and dists.dss) and GENERATOR_NAME.
fetch_and_build_generator() {
  [[ -f "$PIN" ]] || die "no generator pin at $PIN; copy $SCRIPT_DIR/tpch-dbgen.pin.example and fill it in, or pass --pin"
  local source ref sha dir build
  source="$(pin_value DBGEN_SOURCE)"
  ref="$(pin_value DBGEN_REF)"
  sha="$(pin_value DBGEN_SHA256)"
  dir="$(pin_value DBGEN_DIR)"
  build="$(pin_value DBGEN_BUILD)"
  GENERATOR_NAME="$(pin_value DBGEN_NAME)"
  [[ -n "$source" ]] || die "DBGEN_SOURCE is empty in $PIN"
  [[ -n "$GENERATOR_NAME" ]] || die "DBGEN_NAME is empty in $PIN"

  local target="$WORK/generator"
  rm -rf "$target"
  if [[ -d "$source" ]]; then
    mkdir -p "$target"
    cp -R "$source/." "$target/"
  elif [[ "$source" == *.zip ]]; then
    [[ -f "$source" ]] || die "DBGEN_SOURCE $source does not exist"
    if [[ -n "$sha" ]]; then
      local actual
      actual="$(shasum -a 256 "$source" | cut -d' ' -f1)"
      [[ "$actual" == "$sha" ]] || die "sha256 of $source is $actual, the pin says $sha"
    fi
    mkdir -p "$target"
    unzip -q "$source" -d "$target"
  else
    [[ -n "$ref" ]] || die "DBGEN_REF (a full commit) is required for a git DBGEN_SOURCE"
    git clone --quiet "$source" "$target"
    git -C "$target" -c advice.detachedHead=false checkout --quiet "$ref"
    [[ "$(git -C "$target" rev-parse HEAD)" == "$ref" ]] || die "DBGEN_REF must be a full commit, got $ref"
  fi

  DBGEN_HOME="$target/${dir:-.}"
  [[ -d "$DBGEN_HOME" ]] || die "DBGEN_DIR $dir is not in the generator source"
  echo "Building $GENERATOR_NAME in $DBGEN_HOME"
  if [[ -n "$build" ]]; then
    (cd "$DBGEN_HOME" && bash -c "$build")
  else
    if [[ ! -f "$DBGEN_HOME/Makefile" && -f "$DBGEN_HOME/makefile.suite" ]]; then
      sed -e 's/^CC[[:space:]]*=.*/CC = gcc/' \
          -e 's/^DATABASE[[:space:]]*=.*/DATABASE = ORACLE/' \
          -e 's/^MACHINE[[:space:]]*=.*/MACHINE = LINUX/' \
          -e 's/^WORKLOAD[[:space:]]*=.*/WORKLOAD = TPCH/' \
          "$DBGEN_HOME/makefile.suite" > "$DBGEN_HOME/Makefile"
    fi
    make -C "$DBGEN_HOME" dbgen
  fi
  [[ -x "$DBGEN_HOME/dbgen" ]] || die "the build did not produce $DBGEN_HOME/dbgen"
}

# S0 (lineitem.tbl) and update sets 1..SETS (lineitem.tbl.u<k>) into $WORK/generated.
generate() {
  local out="$WORK/generated"
  rm -rf "$out"
  mkdir -p "$out"
  # DSS_CONFIG: where dists.dss is; DSS_PATH: where the .tbl files go
  (cd "$DBGEN_HOME" && DSS_CONFIG="$DBGEN_HOME" DSS_PATH="$out" ./dbgen -f -s "$SF" -T L)
  (cd "$DBGEN_HOME" && DSS_CONFIG="$DBGEN_HOME" DSS_PATH="$out" ./dbgen -f -s "$SF" -U "$SETS")
  [[ -f "$out/lineitem.tbl" ]] || die "the generator wrote no lineitem.tbl into $out"
  for k in $(seq 1 "$SETS"); do
    [[ -f "$out/lineitem.tbl.u$k" ]] || die "the generator wrote no lineitem.tbl.u$k into $out"
  done
}

classpath() {
  local file="${CLASSPATH_FILE:-$WORK/classpath.txt}"
  if [[ ! -s "$file" ]]; then
    echo "Resolving the perf module's dependencies into $file"
    (cd "$REPO_DIR" && ./mvnw -B -q -Pfusion-perf,skip-dashboard-build -pl tools/fusion-perf \
      dependency:build-classpath -Dmdep.outputFile="$file")
  fi
  cat "$file"
}

mkdir -p "$WORK"
INPUTS="$WORK/inputs"
rm -rf "$INPUTS"
if [[ $SYNTHETIC -eq 1 ]]; then
  GENERATOR_NAME="synthetic (prepare_inputs.py --synthetic)"
  python3 "$SCRIPT_DIR/prepare_inputs.py" --synthetic --sf "$SF" --sets "$SETS" \
    --rf1-share "$RF1_SHARE" --out "$INPUTS"
else
  fetch_and_build_generator
  generate
  python3 "$SCRIPT_DIR/prepare_inputs.py" --sf "$SF" --sets "$SETS" --rf1-share "$RF1_SHARE" \
    --s0 "$WORK/generated/lineitem.tbl" --updates "$WORK/generated" --out "$INPUTS"
fi

args=(--inputs "$INPUTS" --location "$LOCATION" --sets "$SETS" --region "$REGION"
  --property "perf.generator=$GENERATOR_NAME"
  --property "perf.sf=$SF"
  --property "perf.sets=$SETS"
  --property "perf.rf1-share=$RF1_SHARE"
  --property "perf.tool-commit=$(git -C "$REPO_DIR" rev-parse HEAD 2>/dev/null || echo unknown)")
if [[ -n "$S3_ENDPOINT" ]]; then
  args+=(--s3-endpoint "$S3_ENDPOINT")
fi
echo "Writing the dataset to $LOCATION"
java -cp "$(classpath)" "$SCRIPT_DIR/BuildDataset.java" "${args[@]}" | tee "$WORK/variables.txt"
echo
echo "Set these repository variables (also in $WORK/variables.txt)."

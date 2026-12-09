#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modified by Datazip Inc. in 2026
#
# Try phase of the pre-built dataset design (decision 2): run the regression on a dataset for N
# cycles (default 3), tearing the core stack down and bringing it up between cycles, and report
# each type's durations (median, mean, spread) and the tear-down and bring-up times.
#
#   try_cycles.sh [cycles]
#
# Run from the repository root, with the stack down and the dataset already in MinIO
# (scripts/build_dataset.sh, then `stack.sh down --keep-storage`), and the tool built (Main's
# javadoc).
#   CONFIG  settings with regression.dataset-metadata and regression.dataset-snapshot-id set
#           (default tools/fusion-perf/config/regression.properties)
#   OUT     output directory (default tools/fusion-perf/target/try-cycles)
# The stack is left down with its storage kept.

set -uo pipefail

CYCLES="${1:-3}"
CONFIG="${CONFIG:-tools/fusion-perf/config/regression.properties}"
OUT="${OUT:-tools/fusion-perf/target/try-cycles}"
STACK=integration-tests/scripts/stack.sh
CLASSPATH="tools/fusion-perf/target/classes:$(cat tools/fusion-perf/target/classpath.txt)"

mkdir -p "$OUT"
echo "cycle,up_s,run_s,down_s,exit_code" > "$OUT/timings.csv"

for cycle in $(seq 1 "$CYCLES"); do
  echo "=== cycle $cycle of $CYCLES"
  start=$(date +%s)
  if ! "$STACK" up --core; then
    echo "stack did not come up in cycle $cycle" >&2
    "$STACK" down --keep-storage
    exit 2
  fi
  up=$(date +%s)
  java -cp "$CLASSPATH" io.olake.fusion.perf.regression.Main --regression \
    --config "$CONFIG" --results-dir "$OUT/cycle-$cycle"
  code=$?
  ran=$(date +%s)
  "$STACK" down --keep-storage
  down=$(date +%s)
  echo "$cycle,$((up - start)),$((ran - up)),$((down - ran)),$code" >> "$OUT/timings.csv"
  # 1 only means a slower run than the baseline; 2 is an error (for example the integrity check)
  if [[ $code -eq 2 ]]; then
    echo "cycle $cycle ended with an error; stopping" >&2
    exit 2
  fi
done

python3 - "$OUT" "$CYCLES" <<'PY'
import csv, json, statistics, sys
out, cycles = sys.argv[1], int(sys.argv[2])
durations = {}
for cycle in range(1, cycles + 1):
    with open(f"{out}/cycle-{cycle}/results.json") as f:
        for run in json.load(f)["runs"]:
            if run["error"] is None:
                durations.setdefault(run["type"], []).append(run["durationMs"] / 1000)
lines = ["type   runs  median_s  mean_s  min_s  max_s  max/min"]
for kind in ("minor", "major", "full"):
    values = durations.get(kind, [])
    if values:
        lines.append(
            f"{kind:<6} {len(values):>4}  {statistics.median(values):8.1f}  "
            f"{statistics.mean(values):6.1f}  {min(values):5.1f}  {max(values):5.1f}  "
            f"{max(values) / min(values):7.2f}")
with open(f"{out}/timings.csv") as f:
    rows = list(csv.DictReader(f))
for key in ("up_s", "run_s", "down_s"):
    values = [int(row[key]) for row in rows]
    lines.append(f"{key}: mean {statistics.mean(values):.0f} s, values {values}")
text = "\n".join(lines)
print(text)
with open(f"{out}/summary.txt", "w") as f:
    f.write(text + "\n")
PY

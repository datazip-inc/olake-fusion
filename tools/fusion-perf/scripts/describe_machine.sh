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

# Describes the machine and its path to S3, so the performance regression test's runs can be told
# apart by hardware and by network: the CPU model, vCPUs and memory, the cloud region and VM size
# (Azure's instance metadata, when the runner exposes it), the time to read the first 256 MiB of a
# fixed object of the dataset (its largest data file), and how fast the CPU actually is right now.
# Never fails the job: a value that cannot be read is "unknown".
#
# The CPU checks catch a slow host, which the CPU model does not: on a shared host, other tenants
# leave the VM less CPU, and the same work then takes more time and more CPU-seconds.
#   - CPU benchmark: SHA-256 throughput on every vCPU for a few seconds. Lower is slower.
#   - CPU steal: the share of time the hypervisor gave the VM's vCPUs to someone else, during the
#     benchmark, and (for "after") over the whole test since "before".
#
#   describe_machine.sh <label> <out file>
#
# Needs the AWS CLI with credentials, and PERF_DATASET_METADATA (s3://<bucket>/<table>/metadata/
# <file>): the data files are under <table>/data/.

set -uo pipefail

label="${1:?usage: describe_machine.sh <label> <out file>}"
out="${2:?usage: describe_machine.sh <label> <out file>}"
PROBE_BYTES=$((256 * 1024 * 1024))
BENCH_SECONDS=10
# Where "before" leaves its CPU counters, for "after" to measure the steal over the test.
stat_file="$out.cpustat"

# The aggregate CPU counters: total ticks and steal ticks.
cpu_ticks() {
  awk '/^cpu / { total = 0; for (i = 2; i <= NF; i++) total += $i; print total, $9; exit }' \
    /proc/stat 2>/dev/null
}

# The steal share between two "total steal" counter pairs.
steal_share() {
  awk -v a="$1" -v b="$2" 'BEGIN {
    split(a, x, " "); split(b, y, " "); total = y[1] - x[1]
    if (total > 0) printf "%.1f %%", 100 * (y[2] - x[2]) / total; else print "unknown"
  }'
}

cpu="$(lscpu 2>/dev/null | sed -n 's/^Model name: *//p' | head -1)"
azure="$(curl -sf --max-time 3 -H Metadata:true \
  'http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01' 2>/dev/null)"
region="$(jq -r '.location // empty' <<<"$azure" 2>/dev/null)"
vm_size="$(jq -r '.vmSize // empty' <<<"$azure" 2>/dev/null)"

# The largest data file: the same object every run, as long as the dataset is the same.
s3_read="unknown"
table="${PERF_DATASET_METADATA%/metadata/*}"
if [[ -n "${PERF_DATASET_METADATA:-}" && "$table" != "$PERF_DATASET_METADATA" ]]; then
  bucket_and_key="${table#s3://}"
  bucket="${bucket_and_key%%/*}"
  key="$(aws s3 ls "$table/data/" --recursive 2>/dev/null | sort -k3 -n | tail -1 | awk '{print $4}')"
  if [[ -n "$key" ]]; then
    start=$(date +%s.%N)
    if aws s3api get-object --bucket "$bucket" --key "$key" \
      --range "bytes=0-$((PROBE_BYTES - 1))" /tmp/s3-probe >/dev/null 2>&1; then
      end=$(date +%s.%N)
      bytes=$(stat -c %s /tmp/s3-probe)
      s3_read="$(awk -v b="$bytes" -v s="$start" -v e="$end" \
        'BEGIN { printf "%.1f MiB in %.1f s (%.1f MiB/s)", b / 1048576, e - s, b / 1048576 / (e - s) }')"
    fi
    rm -f /tmp/s3-probe
  fi
fi

bench="unknown"
bench_steal="unknown"
ticks_start="$(cpu_ticks)"
mbps="$(openssl speed -seconds "$BENCH_SECONDS" -bytes 16384 -multi "$(nproc)" sha256 2>/dev/null \
  | awk '/^sha256/ { v = $NF; sub(/k$/, "", v); print v / 1000 }' | tail -1)"
ticks_end="$(cpu_ticks)"
if [[ -n "$mbps" ]]; then
  bench="$(printf "%.0f MB/s SHA-256 on %s vCPUs (%s s)" "$mbps" "$(nproc)" "$BENCH_SECONDS")"
fi
if [[ -n "$ticks_start" && -n "$ticks_end" ]]; then
  bench_steal="$(steal_share "$ticks_start" "$ticks_end")"
fi

test_steal=""
if [[ "$label" == "after" && -s "$stat_file" && -n "$ticks_start" ]]; then
  test_steal="$(steal_share "$(cat "$stat_file")" "$ticks_start")"
fi
[[ -n "$ticks_end" ]] && echo "$ticks_end" >"$stat_file"

{
  echo "[$label] $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "runner:   ${RUNNER_NAME:-unknown}"
  echo "cpu:      ${cpu:-unknown}"
  echo "vcpus:    $(nproc 2>/dev/null || echo unknown)"
  echo "memory:   $(free -g 2>/dev/null | awk '/^Mem:/ { print $2 " GiB" }')"
  echo "region:   ${region:-unknown}"
  echo "vm size:  ${vm_size:-unknown}"
  echo "S3 read:  $s3_read"
  echo "CPU bench: $bench"
  echo "CPU steal: $bench_steal during the benchmark"
  [[ -n "$test_steal" ]] && echo "CPU steal: $test_steal over the test"
} | tee -a "$out"
exit 0

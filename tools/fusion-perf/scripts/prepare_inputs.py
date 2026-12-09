#!/usr/bin/env python3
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
"""Prepares the TPC-H inputs of a perf dataset under one directory (called by build_dataset.sh).

  out/lineitem.tbl        S0
  out/rf1/set-<k>.tbl     set k inserts: rf1-share of SF x 3,750 lineitem rows
  out/rf3/set-<k>.tbl     set k update keys: the rest, lines "l_orderkey|l_linenumber"

With the default rf1-share of 0.4 a set is SF x 1,500 RF1 rows and SF x 2,250 RF3 keys, as in the
KR1 benchmark. RF3 keys: 80 % strided S0 rows and 20 % rows of RF1 set k-1 taken with a fixed step;
100 % S0 rows for k = 1. Deterministic, so every rerun gets the same sets.

From dbgen output (TPC-H dbgen: `./dbgen -s SF -T L` and `./dbgen -s SF -U SETS`):
  prepare_inputs.py --sf 0.1 --sets 20 --s0 lineitem.tbl --updates . --out inputs
Small synthetic data, no dbgen (for a smoke run):
  prepare_inputs.py --synthetic --s0-rows 2000 --sets 5 --sf 0.04 --out inputs
"""
import argparse
import os
import random
import shutil


def keys_of(lines):
    keys = []
    for line in lines:
        fields = line.split("|")
        keys.append((fields[0], fields[3]))
    return keys


def synthetic_row(rng, order_key, line_number):
    quantity = rng.randint(1, 50)
    return (f"{order_key}|{rng.randint(1, 200000)}|{rng.randint(1, 10000)}|{line_number}|"
            f"{quantity}.00|{quantity * 1000}.00|0.04|0.02|N|O|1996-03-13|1996-02-12|1996-03-22|"
            f"DELIVER IN PERSON|TRUCK|original comment|")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sf", type=float, required=True, help="scale factor (sets the set sizes)")
    parser.add_argument("--sets", type=int, required=True, help="number of CDC sets to prepare")
    parser.add_argument("--out", required=True, help="output directory")
    parser.add_argument("--s0", help="dbgen lineitem.tbl")
    parser.add_argument("--updates", help="directory with dbgen lineitem.tbl.u1 ... lineitem.tbl.u<sets>")
    parser.add_argument("--synthetic", action="store_true", help="generate small data instead of dbgen")
    parser.add_argument("--s0-rows", type=int, default=2000, help="synthetic S0 rows (4 per order)")
    parser.add_argument("--rf1-share", type=float, default=0.4,
                        help="share of RF1 insert rows in a set, 0 to 1; the rest are RF3 updates")
    args = parser.parse_args()
    if not 0 <= args.rf1_share <= 1:
        parser.error("--rf1-share must be between 0 and 1")

    set_rows = max(1, round(args.sf * 3750))
    rf1_rows = round(set_rows * args.rf1_share)
    rf3_rows = set_rows - rf1_rows
    os.makedirs(os.path.join(args.out, "rf1"), exist_ok=True)
    os.makedirs(os.path.join(args.out, "rf3"), exist_ok=True)
    rng = random.Random(117)

    if args.synthetic:
        orders = max(1, args.s0_rows // 4)
        s0 = [synthetic_row(rng, o, l) for o in range(1, orders + 1) for l in range(1, 5)]
        with open(os.path.join(args.out, "lineitem.tbl"), "w") as f:
            f.write("\n".join(s0) + "\n")
    else:
        if not args.s0 or not args.updates:
            parser.error("--s0 and --updates are required without --synthetic")
        shutil.copyfile(args.s0, os.path.join(args.out, "lineitem.tbl"))
        with open(args.s0) as f:
            s0 = f.read().splitlines()
    base_keys = keys_of(s0)

    previous_rf1 = []
    next_order = 10_000_000_000  # synthetic RF1 order keys, far above S0's
    for k in range(1, args.sets + 1):
        if args.synthetic:
            rf1 = []
            while len(rf1) < rf1_rows:
                rf1.extend(synthetic_row(rng, next_order, l) for l in range(1, 5))
                next_order += 1
            rf1 = rf1[:rf1_rows]
        else:
            with open(os.path.join(args.updates, f"lineitem.tbl.u{k}")) as f:
                rf1 = f.read().splitlines()[:rf1_rows]
        with open(os.path.join(args.out, "rf1", f"set-{k}.tbl"), "w") as f:
            f.write("".join(line + "\n" for line in rf1))

        from_rf1 = 0 if k == 1 else min(len(previous_rf1), rf3_rows - round(rf3_rows * 0.8))
        from_base = rf3_rows - from_rf1
        stride = max(1, len(base_keys) // max(1, from_base))
        offset = (k * 7919) % len(base_keys)
        keys = [base_keys[(offset + j * stride) % len(base_keys)] for j in range(from_base)]
        if from_rf1:
            rf1_keys = keys_of(previous_rf1)
            step = max(1, len(rf1_keys) // from_rf1)
            keys += rf1_keys[::step][:from_rf1]
        with open(os.path.join(args.out, "rf3", f"set-{k}.tbl"), "w") as f:
            f.write("".join(f"{o}|{l}\n" for o, l in dict.fromkeys(keys)))
        previous_rf1 = rf1

    print(f"{len(s0)} S0 rows; {args.sets} sets of {rf1_rows} RF1 rows and up to {rf3_rows} RF3 keys in {args.out}")


if __name__ == "__main__":
    main()

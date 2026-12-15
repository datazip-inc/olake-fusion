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

# The pinned TPC-H generator (tpch-dbgen.pin.example), shared by build_dataset.sh and
# benchmark.sh. Sourced, not run: the caller sets PIN, WORK and SCRIPT_DIR, and defines die.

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
      sed -e 's/^CC[[:space:]]*=.*/CC = cc/' \
          -e 's/^DATABASE[[:space:]]*=.*/DATABASE = ORACLE/' \
          -e 's/^MACHINE[[:space:]]*=.*/MACHINE = LINUX/' \
          -e 's/^WORKLOAD[[:space:]]*=.*/WORKLOAD = TPCH/' \
          "$DBGEN_HOME/makefile.suite" > "$DBGEN_HOME/Makefile"
    fi
    # dbgen is pre-C99 code: GCC 15 and later default to C23 and reject it, so build it as gnu89.
    # macOS has no <malloc.h> (bm_utils.c, varsub.c include it); a one-line stand-in gives them
    # <stdlib.h>, which declares everything they use. Both leave the generated data unchanged.
    local cc="${CC:-cc} -std=gnu89"
    if ! echo '#include <malloc.h>' | ${CC:-cc} -E -x c - >/dev/null 2>&1; then
      mkdir -p "$DBGEN_HOME/.malloc-shim"
      echo '#include <stdlib.h>' > "$DBGEN_HOME/.malloc-shim/malloc.h"
      cc="$cc -I$DBGEN_HOME/.malloc-shim"
    fi
    make -C "$DBGEN_HOME" CC="$cc" dbgen
  fi
  [[ -x "$DBGEN_HOME/dbgen" ]] || die "the build did not produce $DBGEN_HOME/dbgen"
}

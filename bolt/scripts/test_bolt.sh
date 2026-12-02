#!/bin/bash

# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

# Runs Bolt's GPU unit tests: the GPU instances of the CPU/GPU-parameterized OrderBy and Aggregation
# suites, and the cuDF plan-printing case. Needs a GPU (docker run --gpus all).
#
# Usage: test_bolt.sh [extra gtest args...]
# Writes gtest XML reports to ${RESULTS_DIR} and exits non-zero if any test fails.
set -euo pipefail

BOLT_SRC=${BOLT_SRC:-/opt/bolt}
BUILD_TYPE=${BUILD_TYPE:-Release}
RESULTS_DIR=${RESULTS_DIR:-/tmp/bolt-test-results}
BUILD_DIR="${BOLT_SRC}/_build/${BUILD_TYPE}"

nvidia-smi -L

# Conan's run environment puts the cudf/25.06 package and the shared third-party libraries on
# LD_LIBRARY_PATH.
set +u
# shellcheck disable=SC1091
source "${BUILD_DIR}/generators/conanrun.sh"
set -u

mkdir -p "${RESULTS_DIR}"
status=0
run() {
  local binary=$1 filter=$2
  shift 2
  echo "=== ${binary} --gtest_filter=${filter}"
  # ctest runs Bolt's exec tests from the source directory, which some tests read data from.
  (cd "${BOLT_SRC}/bolt/exec/tests" &&
    "${BUILD_DIR}/bolt/exec/tests/${binary}" --gtest_filter="${filter}" \
      --gtest_output="xml:${RESULTS_DIR}/${binary}.xml" "$@") || status=1
}

run bolt_exec_test '*/GPU:PlanNodeToStringTest.orderBy' "$@"
run bolt_exec_aggregation_test '*/GPU' "$@"
exit "${status}"

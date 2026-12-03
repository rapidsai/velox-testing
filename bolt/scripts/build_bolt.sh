#!/bin/bash

# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

# Builds Bolt with the cuDF backend (Conan option enable_cudf) and the test binaries that contain
# Bolt's GPU unit tests. cudf/25.06 comes from the recipe in bolt/conan/cudf, which repackages the
# prebuilt RAPIDS libcudf wheels, so the build uses gcc and libstdc++ to match them.
#
# Usage: build_bolt.sh deps    # Conan profile, recipes and third-party packages only
#        build_bolt.sh build   # configure Bolt and build the GPU test binaries
#
# The deps step reads only conanfile.py and scripts/ from the Bolt tree, so a Docker layer that
# runs it stays cached until Bolt's dependencies change.
set -euo pipefail

MODE=${1:?usage: build_bolt.sh deps|build}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BOLT_SRC=${BOLT_SRC:-/opt/bolt}
BUILD_TYPE=${BUILD_TYPE:-Release}
NUM_THREADS=${NUM_THREADS:-$(nproc)}
CCI_REPOSITORY=${CCI_REPOSITORY:-https://github.com/bytedance/conan-center-index.git}
CCI_REF=${CCI_REF:-main}
CMAKE_VERSION=3.31.10
BOLT_GPU_TEST_TARGETS=(bolt_exec_test bolt_exec_aggregation_test)

export CONAN_HOME=${CONAN_HOME:-/opt/conan}
export BOLT_TEST_LINKAGE=shared NUM_THREADS

CONAN_ARGS=(
  --name=bolt --version=main
  -pr:h host-profile -pr:b build-profile
  -s "&:build_type=${BUILD_TYPE}" -s build_type=Release
  -o "bolt/*:spark_compatible=False" -o "bolt/*:enable_testutil=True" -o "bolt/*:enable_cudf=True"
  -c "bolt/*:tools.build:skip_test=False"
  --build=missing
)

setup_conan() {
  # Same remote layout as Bolt's scripts/install-bolt-deps.sh, which needs a git checkout.
  if [[ ! -d "${CONAN_HOME}/conan-center-index" ]]; then
    git clone --quiet --depth 1 --branch "${CCI_REF}" "${CCI_REPOSITORY}" "${CONAN_HOME}/conan-center-index"
  fi
  conan remote remove conancenter > /dev/null 2>&1 || true
  conan remote remove bolt-cci-local > /dev/null 2>&1 || true
  conan remote add --index 0 --type local-recipes-index bolt-cci-local "${CONAN_HOME}/conan-center-index"

  python3 "${BOLT_SRC}/scripts/configure-conan-profile.py" --compiler gcc-14 --libcxx libstdc++11
  # Conan's source build of cmake fails on Ubuntu 24.04; use the pip-installed cmake instead.
  local profile
  for profile in host-profile build-profile; do
    printf '\n[platform_tool_requires]\ncmake/%s\n' "${CMAKE_VERSION}" >> "${CONAN_HOME}/profiles/${profile}"
  done

  conan export "${SCRIPT_DIR}/../conan/cudf" --version 25.06
}

case "${MODE}" in
  deps)
    setup_conan
    cd "${BOLT_SRC}"
    conan install . "${CONAN_ARGS[@]}"
    ;;
  build)
    cd "${BOLT_SRC}"
    BOLT_CONAN_CONFIGURE_ONLY=1 conan build . "${CONAN_ARGS[@]}"
    cmake --build "_build/${BUILD_TYPE}" --target "${BOLT_GPU_TEST_TARGETS[@]}" -j "${NUM_THREADS}"
    ;;
  *)
    echo "unknown mode: ${MODE}" >&2
    exit 1
    ;;
esac

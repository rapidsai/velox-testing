# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

# Bolt built with its cuDF backend, plus the binaries that hold Bolt's GPU unit tests.
# Build context: a directory with velox-testing/ and bolt/ checkouts side by side.
#   docker build -f velox-testing/bolt/docker/bolt_cudf_build.dockerfile .
# Run the tests: docker run --gpus all IMAGE /opt/velox-testing/bolt/scripts/test_bolt.sh
# The deps stage (--target deps) has the toolchain and Bolt's Conan packages; mounting a Bolt checkout
# at /opt/bolt and running build_bolt.sh build in it gives an incremental development build.

ARG CUDA_VERSION=12.9.1
FROM nvidia/cuda:${CUDA_VERSION}-devel-ubuntu24.04 AS deps
SHELL ["/bin/bash", "-c"]

ARG NUM_THREADS=16

RUN <<EOF
set -euxo pipefail
apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
  autoconf automake ca-certificates curl gcc-14 g++-14 git libtool make patch perl pkg-config \
  python3 python3-venv
rm -rf /var/lib/apt/lists/*
python3 -m venv /opt/conan-venv
/opt/conan-venv/bin/pip install --no-cache-dir 'conan==2.33.0' 'cmake==3.31.10'
EOF

ENV PATH=/opt/conan-venv/bin:${PATH} \
    CONAN_HOME=/opt/conan \
    BOLT_SRC=/opt/bolt

COPY velox-testing/bolt/conan /opt/velox-testing/bolt/conan
COPY velox-testing/bolt/scripts/build_bolt.sh /opt/velox-testing/bolt/scripts/build_bolt.sh

# Third-party packages depend only on Bolt's recipe and its Conan helper scripts, so this layer is
# reused until those change.
COPY bolt/conanfile.py /opt/bolt/conanfile.py
COPY bolt/scripts /opt/bolt/scripts
RUN NUM_THREADS=${NUM_THREADS} /opt/velox-testing/bolt/scripts/build_bolt.sh deps \
 && conan cache clean '*' --source --build --temp

FROM deps AS build
ARG NUM_THREADS=16
COPY velox-testing/bolt/scripts/test_bolt.sh /opt/velox-testing/bolt/scripts/test_bolt.sh
COPY bolt /opt/bolt
RUN NUM_THREADS=${NUM_THREADS} /opt/velox-testing/bolt/scripts/build_bolt.sh build

WORKDIR /opt/bolt

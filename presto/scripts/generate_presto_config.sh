#!/usr/bin/env bash

# SPDX-FileCopyrightText: Copyright (c) 2025-2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

RED='\033[0;31m'
YELLOW='\033[1;33m'
GREEN='\033[0;32m'
NC='\033[0m' # No Color

function echo_error {
  echo -e "${RED}$1${NC}"
  exit 1
}

function echo_warning {
  echo -e "${YELLOW}$1${NC}"
}

function echo_success {
  echo -e "${GREEN}$1${NC}"
}

# Compute the directory where this script resides
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ ! -x "${SCRIPT_DIR}/../pbench/pbench" ]; then
  echo_error "ERROR: generate_presto_config.sh script cannot find pbench at ${SCRIPT_DIR}/../pbench/pbench"
fi

# This function duplicates the worker configs when we are running multiple workers.
# It also adds certain config options to the workers if those options apply only to multi-worker environments.
function duplicate_worker_configs() {
  local worker_id=$1
  echo "Duplicating worker configs for GPU ID $worker_id"
  local worker_config="${CONFIG_DIR}/etc_worker_${worker_id}"
  local coord_config="${CONFIG_DIR}/etc_coordinator"
  local worker_native_config="${worker_config}/config_native.properties"
  local coord_native_config="${coord_config}/config_native.properties"
  # Need to stagger the port numbers because ucx exchange currently expects to be exactly
  # 3 higher than the http port.
  local http_port="10$(printf "%02d\n" "$worker_id")0"
  local exch_port="10$(printf "%02d\n" "$worker_id")3"
  rm -rf ${worker_config}
  cp -r ${CONFIG_DIR}/etc_worker ${worker_config}

  # Some configs should only be applied if we are in a multi-worker environment.
  if [[ ${NUM_WORKERS} -gt 1 ]]; then
    sed -i "s+single-node-execution-enabled.*+single-node-execution-enabled=false+g" ${coord_native_config} ${worker_native_config}
    # make cudf.exchange=true if we are running multiple workers
    sed -i "s+cudf.exchange=false+cudf.exchange=true+g" ${worker_native_config}
  fi

  # Each worker node needs to have it's own http-server port.  This isn't used, but
  # the cudf.exchange server port is currently hard-coded to be the server port +3
  # and that needs to be unique for each worker.
  sed -i "s+http-server\.http\.port.*+http-server\.http\.port=${http_port}+g" ${worker_native_config}
  sed -i "s+cudf.exchange.server.port=.*+cudf.exchange.server.port=${exch_port}+g" ${worker_native_config}
  # Give each worker a unique id.
  sed -i "s+node\.id.*+node\.id=worker_${worker_id}+g" ${worker_config}/node.properties
}

# get host values (overridable: PRESTO_NPROC / PRESTO_MEMORY_GB, e.g. from a benchmark driver)
NPROC=${PRESTO_NPROC:-$(nproc)}
# Size from MemTotal, not lsmem's online memory: lsmem includes the memory the kernel keeps for
# itself, and Velox's MmapAllocator maps system-memory-gb in ONE mmap that the kernel refuses
# (default heuristic overcommit) when it exceeds MemTotal + swap - seen on a 2.3 TB host.
if [[ -n "${PRESTO_MEMORY_GB:-}" ]]; then
  RAM_GB=${PRESTO_MEMORY_GB}
else
  RAM_GB=$(awk '/^MemTotal:/ {print int($2 / (1024*1024)); }' /proc/meminfo)
fi

# variant-specific behavior
# for GPU you must set vcpu_per_worker to a small number, not the CPU count
if [[ -z ${VARIANT_TYPE} || ! ${VARIANT_TYPE} =~ ^(cpu|gpu|java)$ ]]; then
  echo_error "ERROR: VARIANT_TYPE must be set to a valid variant type (cpu, gpu, java)."
fi
if [[ -z ${VCPU_PER_WORKER:-} ]]; then
  if [[ "${VARIANT_TYPE}" == "gpu" ]]; then
    VCPU_PER_WORKER=2
  else
    VCPU_PER_WORKER=${NPROC}
  fi
fi
# Velox's parallel hash join build supports at most 255 build drivers per join.
if (( VCPU_PER_WORKER > 255 )); then
  echo_warning "WARNING: VCPU_PER_WORKER=${VCPU_PER_WORKER} becomes task.max-drivers-per-task, but Velox limits a hash join build to 255 drivers (VELOX_CHECK_LE(1 + otherTables_.size(), std::numeric_limits<uint8_t>::max())), so queries with hash joins may fail. Set VCPU_PER_WORKER to 255 or less to avoid this." >&2
fi

# move to config directory
pushd "${SCRIPT_DIR}/../docker/config" >/dev/null

# always move back even on failure
trap "popd > /dev/null" EXIT

CONFIG_DIR=generated/${VARIANT_TYPE}

# generate only if no existing config or overwrite flag is set
if [[ ! -d ${CONFIG_DIR} || "${OVERWRITE_CONFIG}" == "true" ]]; then
  echo "Generating Presto Config files for '${VARIANT_TYPE}' for host with ${NPROC} CPU cores and ${RAM_GB}GB RAM${PRESTO_MEMORY_GB:+ (PRESTO_MEMORY_GB override)}"

  # (re-)generate the config.json file
  rm -rf ${CONFIG_DIR}
  mkdir -p ${CONFIG_DIR}
  cat >${CONFIG_DIR}/config.json <<EOF
{
    "cluster_size": "small",
    "coordinator_instance_type": "${NPROC}-core CPU and ${RAM_GB}GB RAM",
    "coordinator_instance_ebs_size": 50,
    "worker_instance_type": "${NPROC}-core CPU and ${RAM_GB}GB RAM",
    "worker_instance_ebs_size": 50,
    "number_of_workers": ${NUM_WORKERS},
    "memory_per_node_gb": ${RAM_GB},
    "vcpu_per_worker": ${VCPU_PER_WORKER},
    "fragment_result_cache_enabled": true,
    "data_cache_enabled": true
}
EOF

  # run pbench to generate the config files
  # hide default pbench logging which goes to stderr so we only see any errors
  if "${SCRIPT_DIR}/../pbench/pbench" genconfig -p params.json -t template ${CONFIG_DIR} 2>&1 | grep '\{\"level":"error"'; then
    echo_error "ERROR: Errors reported by pbench genconfig. Configs were not generated successfully."
  fi

  if [ -n "${HIVE_METASTORE_URI:-}" ]; then
    sed -i 's/hive.metastore=file/#hive.metastore=file/' "${CONFIG_DIR}/etc_coordinator/catalog/hive.properties" "${CONFIG_DIR}/etc_worker/catalog/hive.properties"
    sed -i "s|hive.metastore.catalog.dir=.*|hive.metastore.uri=${HIVE_METASTORE_URI}|" "${CONFIG_DIR}/etc_coordinator/catalog/hive.properties" "${CONFIG_DIR}/etc_worker/catalog/hive.properties"
  fi

  # Override the Velox native allocator (see use-mmap-allocator in
  # etc_worker/config_native.properties). Set by the slurm launchers from
  # CLUSTER_{GPU,CPU}_USE_MMAP_ALLOCATOR; defaults to the template's "true"
  # (Presto C++ default) when unset, e.g. for non-slurm/Docker workflows.
  if [ -n "${USE_MMAP_ALLOCATOR:-}" ]; then
    sed -i "s+^use-mmap-allocator=.*+use-mmap-allocator=${USE_MMAP_ALLOCATOR}+g" "${CONFIG_DIR}/etc_worker/config_native.properties"
  fi

  # Apply variant-specific override files by appending them to the generated configs
  OVERRIDES_DIR="${SCRIPT_DIR}/../docker/config/template/overrides/${VARIANT_TYPE}"
  if [[ -d "${OVERRIDES_DIR}" ]]; then
    mapfile -d '' override_files < <(find "${OVERRIDES_DIR}" -type f -print0)
    for src_file in "${override_files[@]}"; do
      rel_path="${src_file#${OVERRIDES_DIR}/}"
      dest_file="${CONFIG_DIR}/${rel_path}"
      if [[ -f "${dest_file}" ]]; then
        cat "${src_file}" >> "${dest_file}"
      fi
    done
  fi

  # success message
  echo_success "Configs were generated successfully"
else
  # otherwise, reuse existing config
  echo_success "Reusing existing Presto Config files for '${VARIANT_TYPE}'"
fi

# GPU only: cudf.allow_cpu_fallback. CUDF_ALLOW_CPU_FALLBACK=false (start_native_gpu_presto.sh
# --no-cpu-fallback) makes operators that cuDF cannot execute fail instead of running on the CPU.
# Also written to reused configs, so an earlier --no-cpu-fallback start does not leak into later runs.
if [[ "${VARIANT_TYPE}" == "gpu" ]]; then
  CUDF_ALLOW_CPU_FALLBACK=${CUDF_ALLOW_CPU_FALLBACK:-true}
  if [[ ! "${CUDF_ALLOW_CPU_FALLBACK}" =~ ^(true|false)$ ]]; then
    echo_error "ERROR: CUDF_ALLOW_CPU_FALLBACK must be 'true' or 'false'."
  fi
  worker_native_config="${CONFIG_DIR}/etc_worker/config_native.properties"
  sed -i '/^cudf\.allow_cpu_fallback=/d' "${worker_native_config}"
  echo "cudf.allow_cpu_fallback=${CUDF_ALLOW_CPU_FALLBACK}" >> "${worker_native_config}"
  echo "Using cudf.allow_cpu_fallback=${CUDF_ALLOW_CPU_FALLBACK}"
fi

# We want to propagate any changes from the original worker config to the new worker configs even if
# we did not re-generate the configs.
if [[ -n "$NUM_WORKERS" ]]; then
  if [[ -n ${GPU_IDS:-} ]]; then
    WORKER_IDS=($(echo "$GPU_IDS" | tr ',' ' '))
  else
    WORKER_IDS=($(seq 0 $((NUM_WORKERS - 1))))
  fi
  for i in "${WORKER_IDS[@]}"; do
    duplicate_worker_configs $i
  done
fi

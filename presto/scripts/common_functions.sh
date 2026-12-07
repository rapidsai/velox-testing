#!/bin/bash

# SPDX-FileCopyrightText: Copyright (c) 2025-2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

# Strip any userinfo (e.g. "user:token@" or "token@") from an http(s) remote URL so
# credentials embedded in the remote are never persisted in provenance labels, the
# baked provenance.json, shared logs, or benchmark results. SSH URLs are left as-is.
function _strip_url_credentials() {
  printf '%s' "$1" | sed -E 's#^(https?://)[^@/]*@#\1#'
}

# Sets PRESTO_SHA, PRESTO_BRANCH, PRESTO_REPO, VELOX_SHA, VELOX_BRANCH, VELOX_REPO
# by reading the sibling presto and velox repos relative to the given velox-testing root.
function capture_build_provenance() {
  local repo_root="$1"
  PRESTO_SHA=$(git -C "${repo_root}/../presto" rev-parse HEAD 2>/dev/null || echo "")
  PRESTO_BRANCH=$(git -C "${repo_root}/../presto" rev-parse --abbrev-ref HEAD 2>/dev/null || echo "")
  PRESTO_REPO=$(_strip_url_credentials "$(git -C "${repo_root}/../presto" remote get-url origin 2>/dev/null || echo "")")
  VELOX_SHA=$(git -C "${repo_root}/../velox" rev-parse HEAD 2>/dev/null || echo "")
  VELOX_BRANCH=$(git -C "${repo_root}/../velox" rev-parse --abbrev-ref HEAD 2>/dev/null || echo "")
  VELOX_REPO=$(_strip_url_credentials "$(git -C "${repo_root}/../velox" remote get-url origin 2>/dev/null || echo "")")
}

# Set PRESTO_LOG_TAIL_LINES=all to print complete logs.
function print_presto_container_status_and_logs() {
  local -r tail_lines="${PRESTO_LOG_TAIL_LINES:-500}"

  # log container status (whether running or not)
  echo "############ Docker Container Status ############"
  docker ps -a --filter name=presto

  # dump each container's log
  echo "############ Docker Logs (last ${tail_lines} lines) ############"
  local container
  docker ps -a --filter name=presto --format '{{.Names}}' | while IFS= read -r container; do
    [[ -n "${container}" ]] || continue
    echo "############ Log for Container '${container}' ############"
    docker logs --timestamps --tail "${tail_lines}" "${container}" 2>&1
  done
  echo "############ End of Docker Logs ############"
}

function wait_for_worker_node_registration() {
  local host="$1"
  local port="$2"

  if [[ -z "${host}" || -z "${port}" ]]; then
    echo "Error: wait_for_worker_node_registration requires hostname and port arguments."
    exit 1
  fi

  trap "rm -rf node_response.json" RETURN

  echo "Waiting for a worker node to be registered..."
  COORDINATOR_URL=http://${host}:${port}
  echo "Coordinator URL: $COORDINATOR_URL"
  local -r MAX_RETRIES=12
  local retry_count=0
  until curl -s -f -o node_response.json ${COORDINATOR_URL}/v1/node && \
        (( $(jq length node_response.json) > 0 )); do
    if (( $retry_count >= $MAX_RETRIES )); then
      echo "Error: Worker node not registered after 60s. Exiting."
      print_presto_container_status_and_logs
      exit 1
    fi
    sleep 5
    retry_count=$(( retry_count + 1 ))
  done
  echo "Worker node registered"
}

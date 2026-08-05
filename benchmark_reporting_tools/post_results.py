#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "httpx",
# ]
# ///
"""
CLI for posting Velox benchmark results to the API.

The script reads benchmark_result.json from the input directory.
Engine configs and worker logs are read from subdirectories of the
benchmark directory that run_benchmark.sh snapshots at the end of
each run:

    {benchmark_dir}/config/{variant}/   — engine configuration
    {benchmark_dir}/logs/               — server log files

Paths can be overridden with --config-dir and --logs-dir.

Usage:
    python benchmark_reporting_tools/post_results.py /path/to/benchmark_output \
        --sku-name PDX-H100 \
        --storage-configuration-name pdx-lustre-sf-100 \
        --benchmark-name tpch \
        --identifier-hash abc123 \
        --cache-state warm

    # With labels and notes:
    python benchmark_reporting_tools/post_results.py /path/to/benchmark_output \
        --sku-name PDX-H100 \
        --storage-configuration-name pdx-lustre-sf-100 \
        --benchmark-name tpch \
        --identifier-hash abc123 \
        --cache-state warm \
        --label nightly --label cudf-main \
        --notes "Baseline run after cuDF upgrade"

    # Override with explicit paths:
    python benchmark_reporting_tools/post_results.py /path/to/benchmark_output \
        --config-dir /custom/path/to/configs \
        --logs-dir /custom/path/to/logs \
        --sku-name PDX-H100 \
        --storage-configuration-name pdx-lustre-sf-100 \
        --benchmark-name tpch \
        --identifier-hash abc123 \
        --cache-state warm

Environment variables:
    BENCHMARK_API_URL: API URL
    BENCHMARK_API_KEY: API key for authentication

"""

import argparse
import asyncio
import dataclasses
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

import httpx

_LARGE_ASSET_DIRECT_UPLOAD_THRESHOLD_BYTES = 10 * 1024 * 1024

_ENGINE_TO_VARIANT = {
    "presto-velox-gpu": "gpu",
    "presto-velox-cpu": "cpu",
    "presto-java": "java",
}


@dataclasses.dataclass(kw_only=True)
class BenchmarkMetadata:
    benchmark: list[str]
    timestamp: datetime
    engine: str
    kind: str | None = None
    execution_number: int = 1
    worker_count: int | None = None
    node_count: int | None = None
    scale_factor: int | None = None
    gpu_count: int | None = None
    num_drivers: int | None = None
    gpu_name: str | None = None
    image_digest: str | None = None
    presto_sha: str | None = None
    presto_branch: str | None = None
    presto_repo: str | None = None
    velox_sha: str | None = None
    velox_branch: str | None = None
    velox_repo: str | None = None
    data_dir: str | None = None
    session_properties: dict | None = None

    @classmethod
    def from_parsed(cls, raw: dict) -> "BenchmarkMetadata":
        """Extract metadata from the 'context' section of a parsed benchmark_result.json."""
        data = dict(raw["context"])
        data["timestamp"] = datetime.fromisoformat(data["timestamp"].replace("Z", "+00:00"))

        # Normalise legacy string values to a list.
        if isinstance(data.get("benchmark"), str):
            data["benchmark"] = [data["benchmark"]]

        known_fields = {f.name for f in dataclasses.fields(cls)}
        filtered = {k: v for k, v in data.items() if k in known_fields}

        return cls(**filtered)

    def serialize(self) -> dict:
        out = dataclasses.asdict(self)
        out["timestamp"] = out["timestamp"].isoformat()
        return out


@dataclasses.dataclass
class BenchmarkResults:
    benchmark_type: str
    raw_times_ms: dict[str, list[float | None]]
    failed_queries: dict[str, str]

    @classmethod
    def from_parsed(cls, data: dict, benchmark_name: str) -> "BenchmarkResults":
        if benchmark_name not in data:
            raise KeyError(f"Expected '{benchmark_name}' key, got: {sorted(data.keys())}")

        raw_times_ms = data[benchmark_name]["raw_times_ms"]
        failed_queries = data[benchmark_name]["failed_queries"]

        return cls(
            benchmark_type=benchmark_name,
            raw_times_ms=raw_times_ms,
            failed_queries=failed_queries,
        )


def _parse_config_file(file_path: Path) -> dict[str, str]:
    """Parse a key=value config file, ignoring comments and blank lines.

    Args:
        file_path: Path to the config file

    Returns:
        Dictionary of configuration key-value pairs
    """
    config = {}
    for line in file_path.read_text().splitlines():
        line = line.strip()
        # Skip empty lines and comments
        if not line or line.startswith("#"):
            continue
        # Parse key=value
        if "=" in line:
            key, value = line.split("=", 1)
            config[key.strip()] = value.strip()
    return config


def _find_config_file(configs_dir: Path, subdir: str, variant: str | None = None) -> Path | None:
    """Locate a config file under {configs_dir}/{subdir}/.

    When variant is known, the correct properties file is selected directly
    (config_java for 'java', config_native for 'gpu'/'cpu').
    """
    sub = configs_dir / subdir
    if not sub.is_dir():
        return None
    if variant == "java":
        candidate = sub / "config_java.properties"
    elif variant in ("gpu", "cpu"):
        candidate = sub / "config_native.properties"
    else:
        candidate = None
    if candidate and candidate.is_file():
        return candidate
    for fallback in sorted(sub.glob("config_*.properties")):
        return fallback
    return None


@dataclasses.dataclass
class EngineConfig:
    coordinator: dict[str, str]
    worker: dict[str, str]

    @classmethod
    def from_dir(cls, configs_dir: Path, variant: str | None = None) -> "EngineConfig":
        """Load engine configuration from a configs directory.

        Expects the generated layout:
          etc_coordinator/config_*.properties
          etc_worker/config_*.properties

        When variant is provided ('gpu', 'cpu', or 'java'), selects the
        matching properties file (config_native vs config_java).
        """
        coord_file = _find_config_file(configs_dir, "etc_coordinator", variant)
        worker_file = _find_config_file(configs_dir, "etc_worker", variant)
        if coord_file is None or worker_file is None:
            raise FileNotFoundError(
                f"Could not find coordinator/worker config files in {configs_dir}. "
                "Expected etc_coordinator/config_*.properties + etc_worker/config_*.properties."
            )
        coordinator_config = _parse_config_file(coord_file)
        worker_config = _parse_config_file(worker_file)
        return cls(coordinator=coordinator_config, worker=worker_config)

    def serialize(self) -> dict:
        return dataclasses.asdict(self)


def _parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Post Velox benchmark results to the API.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "input_path",
        type=str,
        help="Path to benchmark directory containing benchmark_result.json",
    )
    parser.add_argument(
        "--api-url",
        default=os.environ.get("BENCHMARK_API_URL"),
        help="API URL (default: from BENCHMARK_API_URL env var)",
    )
    parser.add_argument(
        "--api-key",
        default=os.environ.get("BENCHMARK_API_KEY"),
        help="API key for authentication (default: from BENCHMARK_API_KEY env var)",
    )
    parser.add_argument(
        "--sku-name",
        required=True,
        help="Compute hardware SKU name (e.g., 'PDX-H100')",
    )
    parser.add_argument(
        "--storage-configuration-name",
        required=False,
        default=None,
        help="Storage configuration name. Auto-detected from metadata.json in the dataset "
        "directory (via data_dir in benchmark_result.json context) if omitted. "
        "Run register_storage_config.py first to populate metadata.json.",
    )
    parser.add_argument(
        "--cache-state",
        choices=["cold", "warm", "hot", "lukewarm"],
        help="Cache state for the benchmark run",
        required=True,
    )
    parser.add_argument(
        "--engine-name",
        default=None,
        help="Query engine name (overrides the 'engine' field from benchmark_result.json context)",
    )
    parser.add_argument(
        "--identifier-hash",
        default=None,
        help="Unique identifier hash for software environment (e.g. a container image digest). "
        "If omitted, the image_digest from benchmark_result.json context is used.",
    )
    parser.add_argument(
        "--version",
        default=None,
        help="Version string for the query engine (e.g. velox-cudf's version).",
    )
    parser.add_argument(
        "--commit-hash",
        default=None,
        help=(
            "Git commit hash for the query engine. When omitted, it is derived from the image "
            "provenance SHAs as 'presto-<sha>-velox-<sha>'. Unlike branch/repo below, the provenance "
            "SHAs are taken only from the benchmark context and cannot be overridden (there is no "
            "--presto-sha/--velox-sha); use --commit-hash to override the derived value."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the submission data without posting to API",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="Request timeout in seconds (default: 30)",
    )
    parser.add_argument(
        "--is-official",
        action="store_true",
        help="Mark the benchmark run as official",
    )
    parser.add_argument(
        "--upload-logs",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Upload *.log files from the benchmark directory as assets (default: True). Use --no-upload-logs to skip.",
    )
    parser.add_argument(
        "--benchmark-name",
        help="Benchmark definition name",
        required=True,
    )
    parser.add_argument(
        "--velox-branch",
        default=None,
        help="Velox branch used to build the worker image. Defaults to value from image labels in benchmark_result.json.",
    )
    parser.add_argument(
        "--velox-repo",
        default=None,
        help="Velox repository used to build the worker image. Defaults to value from image labels in benchmark_result.json.",
    )
    parser.add_argument(
        "--presto-branch",
        default=None,
        help="Presto branch used to build the worker image. Defaults to value from image labels in benchmark_result.json.",
    )
    parser.add_argument(
        "--presto-repo",
        default=None,
        help="Presto repository used to build the worker image. Defaults to value from image labels in benchmark_result.json.",
    )
    parser.add_argument(
        "--concurrency-streams",
        help="Number of concurrency streams to use for the benchmark run",
        type=int,
        default=1,
    )
    parser.add_argument(
        "--config-dir",
        type=str,
        default=None,
        help="Override config directory. Default: auto-detected from the engine variant "
        "in benchmark_result.json → presto/docker/config/generated/{variant}/.",
    )
    parser.add_argument(
        "--logs-dir",
        type=str,
        default=None,
        help="Override server logs directory. Default: presto/scripts/presto_logs/.",
    )
    parser.add_argument(
        "--label",
        dest="labels",
        action="append",
        default=None,
        metavar="LABEL",
        help="Label to attach to the benchmark run. Can be specified multiple times.",
    )
    parser.add_argument(
        "--notes",
        default=None,
        help="Free-text notes to attach to the benchmark run.",
    )

    return parser.parse_args()


def _normalize_api_url(url: str) -> str:
    """Normalize a user-provided API URL to a base URL.

    Handles various formats:
    - https://example.nvidia.com
    - https://example.nvidia.com/
    - https://example.nvidia.com/api/benchmark
    - https://example.nvidia.com/api/benchmark/

    Returns a normalized base URL (scheme + netloc) without trailing slash.
    """
    parsed = urlparse(url)
    # Reconstruct URL with only scheme and netloc (removes path, query, fragment)
    normalized = urlunparse((parsed.scheme, parsed.netloc, "", "", "", ""))
    # Remove trailing slash if present
    return normalized.rstrip("/")


def _build_submission_payload(
    benchmark_metadata: BenchmarkMetadata,
    benchmark_results: BenchmarkResults,
    engine_config: EngineConfig | None,
    sku_name: str,
    storage_configuration_name: str,
    benchmark_definition_name: str,
    cache_state: str,
    engine_name: str | None,
    identifier_hash: str,
    version: str | None,
    commit_hash: str | None,
    is_official: bool,
    asset_ids: list[int] | None = None,
    concurrency_streams: int = 1,
    validation_results: dict | None = None,
    velox_branch: str | None = None,
    velox_repo: str | None = None,
    velox_sha: str | None = None,
    presto_branch: str | None = None,
    presto_repo: str | None = None,
    presto_sha: str | None = None,
    labels: list[str] | None = None,
    notes: str | None = None,
) -> dict:
    """Build a BenchmarkSubmission payload from parsed dataclasses.

    Args:
        benchmark_metadata: Parsed from the 'context' section of benchmark_result.json
        benchmark_results: Parsed benchmark_result.json as BenchmarkResults
        engine_config: Parsed config files as EngineConfig, optional
        sku_name: Hardware SKU name
        storage_configuration_name: Storage configuration name
        cache_state: Cache state (cold/warm/hot)
        engine_name: Override for engine name (or None to use metadata)
        identifier_hash: Explicit identifier hash
        version: Explicit version (or None for placeholder)
        commit_hash: Explicit commit hash (or None for placeholder)
        is_official: Whether this is an official benchmark run
    """
    # Use engine from metadata if not overridden
    engine = engine_name or benchmark_metadata.engine

    # Use placeholders for version info if not provided
    if version is None:
        version = "unknown"
    # Derive commit_hash from the image provenance SHAs when not explicitly given:
    # "presto-<sha>-velox-<sha>" (worker), "presto-<sha>" (coordinator, no velox).
    # Abbreviate the SHAs to keep the composite value short; the full SHAs are still
    # submitted in the presto_sha/velox_sha engine_config entries.
    if commit_hash is None:
        short = 12
        commit_parts = []
        if presto_sha:
            commit_parts.append(f"presto-{presto_sha[:short]}")
        if velox_sha:
            commit_parts.append(f"velox-{velox_sha[:short]}")
        commit_hash = "-".join(commit_parts) if commit_parts else "unknown"

    # Build query logs from results
    query_logs = []
    execution_order = 0

    raw_times = benchmark_results.raw_times_ms
    failed_queries = benchmark_results.failed_queries

    def _query_sort_key(name: str):
        stripped = name.lstrip("Qq")
        match = re.match(r"(\d+)(.*)", stripped)
        if match:
            return (int(match.group(1)), match.group(2))
        return (float("inf"), name)

    query_names = sorted(raw_times.keys(), key=_query_sort_key)

    per_query_validation = (validation_results or {}).get("queries", {})

    def _get_validation_result(query_name):
        # Look up validation result for this query (keys are lowercase e.g. "q1")
        vkey = "q" + query_name.lstrip("Q").lower()
        vdata = per_query_validation.get(vkey)
        if vdata:
            return {"status": vdata["status"], "message": vdata.get("message")}
        return {"status": "not-validated"}

    for query_name in query_names:
        times = raw_times[query_name]
        is_failed = query_name in failed_queries

        if times is None:
            times = [None]
        validation_result = _get_validation_result(query_name)

        # Each execution becomes a separate query log entry
        for exec_idx, runtime_ms in enumerate(times):
            if is_failed:
                runtime_ms = None
            else:
                assert runtime_ms is not None, "Expected runtime_ms to be not None for non-failed queries"
                runtime_ms = float(runtime_ms)
            query_logs.append(
                {
                    "query_name": query_name.lstrip("Q"),
                    "execution_order": execution_order,
                    "runtime_ms": runtime_ms,
                    "status": "error" if is_failed else "success",
                    "extra_info": {
                        "execution_number": exec_idx + 1,
                    },
                    "validation_result": validation_result,
                }
            )
            execution_order += 1

    # Handle failed queries that may not have times.
    # Queries that failed before producing a result file are always "not-validated"
    # since validate_results.py never ran for them (no parquet to compare against).
    for query_name, error_info in failed_queries.items():
        if query_name not in raw_times:
            query_logs.append(
                {
                    "query_name": query_name.lstrip("Q"),
                    "execution_order": execution_order,
                    "runtime_ms": None,
                    "status": "error",
                    "extra_info": {
                        "error": str(error_info),
                    },
                    "validation_result": _get_validation_result(query_name),
                }
            )
            execution_order += 1

    # Build extra info from metadata, omitting None values
    extra_info = {
        k: v
        for k, v in {
            "kind": benchmark_metadata.kind,
            "gpu_count": benchmark_metadata.gpu_count,
            "gpu_name": benchmark_metadata.gpu_name,
            "num_drivers": benchmark_metadata.num_drivers,
            "execution_number": benchmark_metadata.execution_number,
        }.items()
        if v is not None
    }

    engine_config_payload = engine_config.serialize() if engine_config else {}
    # Add image provenance as separate entries; omit empties so a coordinator-only
    # image (no velox fields) contributes just its presto entries.
    provenance_fields = {
        "presto_branch": presto_branch,
        "presto_sha": presto_sha,
        "presto_repo": presto_repo,
        "velox_branch": velox_branch,
        "velox_sha": velox_sha,
        "velox_repo": velox_repo,
    }
    provenance_fields = {k: v for k, v in provenance_fields.items() if v}
    if provenance_fields:
        engine_config_payload = {**engine_config_payload, **provenance_fields}

    payload: dict = {
        "sku_name": sku_name,
        "storage_configuration_name": storage_configuration_name,
        "benchmark_definition_name": benchmark_definition_name,
        "cache_state": cache_state,
        "query_engine": {
            "engine_name": engine,
            "identifier_hash": identifier_hash,
            "version": version,
            "commit_hash": commit_hash,
        },
        "run_at": benchmark_metadata.timestamp.isoformat(),
        "node_count": benchmark_metadata.node_count or 1,
        "gpu_count": benchmark_metadata.gpu_count or 0,
        "query_logs": query_logs,
        "concurrency_streams": concurrency_streams,
        "engine_config": engine_config_payload,
        "extra_info": extra_info,
        "is_official": is_official,
        "asset_ids": asset_ids,
        "validation_status": (validation_results or {}).get("overall_status", "not-validated"),
    }
    if labels is not None:
        payload["labels"] = labels
    if notes is not None:
        payload["notes"] = notes
    return payload


def _build_http_client(api_url: str, api_key: str, timeout: float) -> httpx.AsyncClient:
    base_url = _normalize_api_url(api_url)
    transport = httpx.AsyncHTTPTransport(retries=3)
    return httpx.AsyncClient(
        base_url=base_url,
        transport=transport,
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=timeout,
    )


async def _s3_presigned_put(
    upload_url: str,
    required_headers: dict[str, Any],
    content: bytes,
    timeout: float,
) -> tuple[int, str]:
    headers = {str(k): str(v) for k, v in required_headers.items()}
    async with httpx.AsyncClient(timeout=timeout) as s3_client:
        response = await s3_client.put(upload_url, headers=headers, content=content)
    return response.status_code, response.text


async def _upload_asset_presigned(
    client: httpx.AsyncClient,
    content: bytes,
    filename: str,
    title: str,
    media_type: str,
    timeout: float,
) -> int:
    url_resp = await client.post(
        "/api/assets/upload-url/",
        json={"original_filename": filename, "media_type": media_type},
    )
    if url_resp.status_code not in (200, 201):
        raise RuntimeError(f"Failed to get upload URL: {url_resp.status_code} {url_resp.text}")

    presign = url_resp.json()
    upload_url = presign["upload_url"]
    s3_key = presign["s3_key"]
    required_headers = presign.get("required_headers") or {}

    put_status, put_body = await _s3_presigned_put(upload_url, required_headers, content, timeout)
    if put_status not in (200, 204):
        raise RuntimeError(f"S3 PUT failed: {put_status} {put_body}")

    complete = await client.post(
        "/api/assets/complete-upload/",
        json={"s3_key": s3_key, "title": title, "media_type": media_type},
    )
    if complete.status_code != 201:
        raise RuntimeError(f"Complete upload failed: {complete.status_code} {complete.text}")
    return complete.json()["asset_id"]


async def _upload_log_files(
    effective_logs_dir: Path,
    benchmark_dir: Path,
    api_url: str,
    api_key: str,
    timeout: float,
    max_concurrency: int = 5,
) -> list[int]:
    """Upload all *.log files from effective_logs_dir as assets, in parallel.

    Args:
        effective_logs_dir: Directory to glob for *.log files
        benchmark_dir: Additional directory that contains the metrics data to upload
        api_url: Base API URL
        api_key: API bearer token
        timeout: Request timeout in seconds
        max_concurrency: Maximum number of concurrent uploads

    Returns:
        List of asset IDs from the uploaded files
    """
    log_files = sorted(effective_logs_dir.glob("*.log"))
    log_files.extend(sorted(effective_logs_dir.glob("*.out")))
    log_files.extend(sorted(effective_logs_dir.glob("*.err")))
    log_files.extend(sorted(effective_logs_dir.glob("*.nsys-rep")))
    metrics_dir = benchmark_dir / "metrics"
    if metrics_dir.is_dir():
        log_files.extend(sorted(metrics_dir.glob("*.json")))
    if not log_files:
        return []

    print(f"  Uploading {len(log_files)} log file(s) (max {max_concurrency} concurrent)...", file=sys.stderr)
    semaphore = asyncio.Semaphore(max_concurrency)

    async with _build_http_client(api_url, api_key, timeout) as client:

        async def _upload_one(log_file: Path) -> int:
            async with semaphore:
                print(f"    Uploading {log_file.name}...", file=sys.stderr)
                content = log_file.read_bytes()
                if log_file.suffix == ".json":
                    media_type = "application/json"
                elif log_file.suffix == ".nsys-rep":
                    media_type = "application/octet-stream"
                else:
                    media_type = "text/plain"

                if len(content) > _LARGE_ASSET_DIRECT_UPLOAD_THRESHOLD_BYTES:
                    print(
                        f"    Using presigned upload for {log_file.name} ({len(content) // (1024 * 1024)} MiB)...",
                        file=sys.stderr,
                    )
                    asset_id = await _upload_asset_presigned(
                        client, content, log_file.name, log_file.name, media_type, timeout
                    )
                else:
                    response = await client.post(
                        "/api/assets/upload/",
                        files={"file": (log_file.name, content, media_type)},
                        data={"title": log_file.name, "media_type": media_type},
                    )
                    if response.status_code >= 400:
                        raise RuntimeError(f"Failed to upload {log_file.name}: {response.status_code} {response.text}")
                    asset_id = response.json()["asset_id"]

                print(f"    Uploaded {log_file.name} (asset_id={asset_id})", file=sys.stderr)
                return asset_id

        asset_ids = await asyncio.gather(*[_upload_one(f) for f in log_files])

    return list(asset_ids)


async def _post_submission(api_url: str, api_key: str, payload: dict, timeout: float) -> tuple[int, str]:
    """Post a benchmark submission to the API.

    Returns:
        Tuple of (status_code, response_text)
    """
    async with _build_http_client(api_url, api_key, timeout) as client:
        response = await client.post("/api/benchmark/", json=payload)
    return response.status_code, response.text


def _resolve_storage_configuration(data_dir: str | None, benchmark_dir: Path) -> str | None:
    """Read storage_configuration_name from metadata.json in the dataset directory.

    Tries {data_dir}/metadata.json first, then falls back to {benchmark_dir}/metadata.json
    (in case metadata was copied alongside the benchmark results).
    """
    candidates: list[Path] = []
    if data_dir:
        candidates.append(Path(data_dir) / "metadata.json")
    candidates.append(benchmark_dir / "metadata.json")

    found_any = False
    for path in candidates:
        if path.exists():
            found_any = True
            try:
                metadata = json.loads(path.read_text())
            except (json.JSONDecodeError, OSError) as e:
                print(f"  Warning: could not read {path}: {e}", file=sys.stderr)
                continue
            name = metadata.get("storage_configuration_name")
            if name:
                print(f"  Auto-detected storage configuration '{name}' from {path}", file=sys.stderr)
                return name
            print(
                f"  Found {path} but it has no storage_configuration_name. "
                "Run register_storage_config.py to register this dataset.",
                file=sys.stderr,
            )

    if not found_any:
        print(
            "  No metadata.json found to auto-detect storage configuration.",
            file=sys.stderr,
        )
    return None


async def _process_benchmark_dir(
    benchmark_dir: Path,
    *,
    sku_name: str,
    storage_configuration_name: str,
    cache_state: str,
    engine_name: str | None,
    identifier_hash: str | None,
    version: str | None,
    commit_hash: str | None,
    is_official: bool,
    dry_run: bool,
    api_url: str,
    api_key: str,
    timeout: float,
    upload_logs: bool = True,
    benchmark_definition_name: str,
    concurrency_streams: int = 1,
    config_dir: Path | None = None,
    logs_dir: Path | None = None,
    velox_branch: str | None = None,
    velox_repo: str | None = None,
    presto_branch: str | None = None,
    presto_repo: str | None = None,
    labels: list[str] | None = None,
    notes: str | None = None,
) -> int:
    """Process a benchmark directory and post results to API.

    Returns:
        0 on success, 1 on failure
    """
    print(f"\nProcessing: {benchmark_dir}", file=sys.stderr)

    # Load metadata and results from benchmark_result.json.
    # The "context" section contains run metadata; benchmark data sits
    # under a top-level key matching the benchmark name (e.g. "tpch").

    result_file = benchmark_dir / "benchmark_result.json"

    try:
        raw = json.loads(result_file.read_text())
    except (json.JSONDecodeError, FileNotFoundError) as e:
        print(f"  Error reading {result_file}: {e}", file=sys.stderr)
        return 1

    try:
        benchmark_metadata = BenchmarkMetadata.from_parsed(raw)
    except (ValueError, KeyError) as e:
        print(f"  Error loading metadata: {e}", file=sys.stderr)
        return 1

    # Resolve storage configuration name: explicit arg → auto-detect from metadata.json.
    resolved_storage_config = _resolve_storage_configuration(benchmark_metadata.data_dir, benchmark_dir)
    if storage_configuration_name is None:
        if resolved_storage_config is None:
            print(
                "  Error: --storage-configuration-name was not provided and could not be "
                "auto-detected. Run register_storage_config.py on the dataset directory first.",
                file=sys.stderr,
            )
            return 1
        storage_configuration_name = resolved_storage_config
    elif resolved_storage_config and resolved_storage_config != storage_configuration_name:
        print(
            f"  Warning: --storage-configuration-name '{storage_configuration_name}' does not "
            f"match '{resolved_storage_config}' found in metadata.json. Proceeding with the "
            "provided value.",
            file=sys.stderr,
        )
    elif resolved_storage_config is None:
        print(
            f"  Warning: --storage-configuration-name '{storage_configuration_name}' could not "
            "be validated — no registered storage_configuration_name found in metadata.json. "
            "Run register_storage_config.py to register this dataset.",
            file=sys.stderr,
        )

    # Fall back to the container image_digest captured in the benchmark
    # results context when no explicit identifier_hash was provided on the CLI.
    if identifier_hash is None:
        identifier_hash = benchmark_metadata.image_digest
    if identifier_hash is None:
        print(
            "  Error: --identifier-hash was not provided and benchmark_result.json "
            "context has no image_digest to fall back to.",
            file=sys.stderr,
        )
        return 1

    # Fall back to image provenance labels captured in the benchmark context.
    velox_branch = velox_branch or benchmark_metadata.velox_branch
    velox_repo = velox_repo or benchmark_metadata.velox_repo
    presto_branch = presto_branch or benchmark_metadata.presto_branch
    presto_repo = presto_repo or benchmark_metadata.presto_repo
    # SHAs come only from the baked image provenance (no CLI override).
    velox_sha = benchmark_metadata.velox_sha
    presto_sha = benchmark_metadata.presto_sha

    # Resolve config directory: explicit override → auto-detect from variant
    effective_config_dir = config_dir
    variant = _ENGINE_TO_VARIANT.get(benchmark_metadata.engine)
    if effective_config_dir is None:
        if variant:
            bundled = benchmark_dir / "config" / variant
            if bundled.is_dir():
                effective_config_dir = bundled
                print(f"  Using bundled config for variant '{variant}': {effective_config_dir}", file=sys.stderr)
            else:
                print(
                    f"  Warning: no config found for variant '{variant}' at {bundled}. "
                    "Use --config-dir to specify one.",
                    file=sys.stderr,
                )
        else:
            print(f"  Could not map engine '{benchmark_metadata.engine}' to a variant.", file=sys.stderr)

    if effective_config_dir and effective_config_dir.exists():
        print(f"  Loading engine config from {effective_config_dir}...", file=sys.stderr)
        try:
            engine_config = EngineConfig.from_dir(effective_config_dir, variant=variant)
        except FileNotFoundError as e:
            print(f"  Warning: could not load engine config: {e}", file=sys.stderr)
            engine_config = None
    else:
        if effective_config_dir:
            print(f"  Warning: config directory does not exist: {effective_config_dir}", file=sys.stderr)
        else:
            print("  Warning: no config directory found. Use --config-dir to specify one.", file=sys.stderr)
        engine_config = None

    validation_results_path = benchmark_dir / "validation_results.json"
    if validation_results_path.exists():
        print("  Loading validation results...", file=sys.stderr)
        validation_results = json.loads(validation_results_path.read_text())
    else:
        print("  No validation results found.", file=sys.stderr)
        validation_results = None

    # Resolve logs directory: explicit override → bundled snapshot inside benchmark_dir
    effective_logs_dir = logs_dir
    if effective_logs_dir is None:
        bundled = benchmark_dir / "logs"
        if bundled.is_dir():
            effective_logs_dir = bundled
            print(f"  Using bundled logs dir: {effective_logs_dir}", file=sys.stderr)

    asset_ids = None
    if upload_logs and effective_logs_dir and effective_logs_dir.exists():
        if dry_run:
            log_files = sorted(effective_logs_dir.glob("*.log"))
            log_files.extend(sorted(effective_logs_dir.glob("*.out")))
            log_files.extend(sorted(effective_logs_dir.glob("*.err")))
            log_files.extend(sorted(effective_logs_dir.glob("*.nsys-rep")))
            metrics_dir = benchmark_dir / "metrics"
            if metrics_dir.is_dir():
                log_files.extend(sorted(metrics_dir.glob("*.json")))
            print(
                f"  [DRY RUN] Would upload {len(log_files)} log file(s) from {effective_logs_dir}: "
                f"{[f.name for f in log_files]}",
                file=sys.stderr,
            )
        else:
            try:
                asset_ids = await _upload_log_files(effective_logs_dir, benchmark_dir, api_url, api_key, timeout)
            except (RuntimeError, httpx.RequestError) as e:
                print(f"  Error uploading logs: {e}", file=sys.stderr)
                return 1
    elif upload_logs:
        print("  No logs directory found; skipping log upload.", file=sys.stderr)

    # Process each benchmark type found in the result file.
    overall_result = 0
    for bench_name in benchmark_metadata.benchmark:
        print(f"\n  Processing benchmark type: {bench_name}", file=sys.stderr)

        try:
            results = BenchmarkResults.from_parsed(raw, benchmark_name=bench_name)
        except (ValueError, KeyError) as e:
            print(f"  Error loading results for '{bench_name}': {e}", file=sys.stderr)
            overall_result = 1
            continue

        try:
            payload = _build_submission_payload(
                benchmark_metadata=benchmark_metadata,
                benchmark_results=results,
                engine_config=engine_config,
                benchmark_definition_name=benchmark_definition_name,
                sku_name=sku_name,
                storage_configuration_name=storage_configuration_name,
                cache_state=cache_state,
                engine_name=engine_name,
                identifier_hash=identifier_hash,
                version=version,
                commit_hash=commit_hash,
                is_official=is_official,
                asset_ids=asset_ids,
                concurrency_streams=concurrency_streams,
                validation_results=validation_results,
                velox_branch=velox_branch,
                velox_repo=velox_repo,
                velox_sha=velox_sha,
                presto_branch=presto_branch,
                presto_repo=presto_repo,
                presto_sha=presto_sha,
                labels=labels,
                notes=notes,
            )
        except Exception as e:
            print(f"  Error building payload for '{bench_name}': {e}", file=sys.stderr)
            overall_result = 1
            continue

        print(f"  Benchmark definition: {payload['benchmark_definition_name']}", file=sys.stderr)
        print(f"  Engine: {payload['query_engine']['engine_name']}", file=sys.stderr)
        print(f"  Identifier hash: {payload['query_engine']['identifier_hash']}", file=sys.stderr)
        print(f"  Node count: {payload['node_count']}", file=sys.stderr)
        print(f"  Query logs: {len(payload['query_logs'])}", file=sys.stderr)
        print(f"  Validation status: {payload['validation_status']}", file=sys.stderr)
        xfail_queries = [
            ql["query_name"]
            for ql in payload["query_logs"]
            if ql.get("validation_result", {}).get("status") == "expected-failure"
        ]
        if xfail_queries:
            unique_xfail = sorted(set(xfail_queries), key=lambda x: int(x))
            print(f"  Expected-failure queries: {unique_xfail}", file=sys.stderr)

        if dry_run:
            print("\n  [DRY RUN] Payload:", file=sys.stderr)
            print(json.dumps(payload, indent=2, default=str))
            continue

        try:
            status_code, response_text = await _post_submission(api_url, api_key, payload, timeout)
            print(f"  Status: {status_code}", file=sys.stderr)
            if status_code >= 400:
                print(f"  Response: {response_text}", file=sys.stderr)
                overall_result = 1
            else:
                print(f"  Success: {response_text}", file=sys.stderr)
        except httpx.RequestError as e:
            print(f"  Error posting for '{bench_name}': {e}", file=sys.stderr)
            overall_result = 1

    return overall_result


async def main() -> int:
    args = _parse_args()

    # Resolve to str (parser already falls back to BENCHMARK_API_URL / BENCHMARK_API_KEY)
    api_url = args.api_url or ""
    api_key = args.api_key or ""

    if not args.dry_run:
        if not api_url:
            print(
                "Error: --api-url or BENCHMARK_API_URL environment variable required",
                file=sys.stderr,
            )
            return 1
        if not api_key:
            print(
                "Error: --api-key or BENCHMARK_API_KEY environment variable required",
                file=sys.stderr,
            )
            return 1

    # Validate input path
    benchmark_dir = Path(args.input_path)
    if not benchmark_dir.is_dir():
        print(f"Error: Input path is not a directory: {args.input_path}", file=sys.stderr)
        return 1

    result = await _process_benchmark_dir(
        benchmark_dir,
        sku_name=args.sku_name,
        storage_configuration_name=args.storage_configuration_name,
        cache_state=args.cache_state,
        engine_name=args.engine_name,
        identifier_hash=args.identifier_hash,
        version=args.version,
        commit_hash=args.commit_hash,
        is_official=args.is_official,
        dry_run=args.dry_run,
        api_url=api_url,
        api_key=api_key,
        timeout=args.timeout,
        upload_logs=args.upload_logs,
        benchmark_definition_name=args.benchmark_name,
        concurrency_streams=args.concurrency_streams,
        config_dir=Path(args.config_dir) if args.config_dir else None,
        logs_dir=Path(args.logs_dir) if args.logs_dir else None,
        velox_branch=args.velox_branch,
        velox_repo=args.velox_repo,
        presto_branch=args.presto_branch,
        presto_repo=args.presto_repo,
        labels=args.labels,
        notes=args.notes,
    )

    return result


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

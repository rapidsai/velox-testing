# Presto GPU

Welcome to the Presto GPU testing and benchmarking infrastructure! This directory contains everything needed to build, deploy, and test Presto with GPU-accelerated native execution using NVIDIA cuDF and Velox.

## Overview

This infrastructure enables running Presto with GPU-accelerated query execution, leveraging the GPU-native Velox execution engine powered by NVIDIA cuDF. For more details about the technology behind GPU acceleration, see the [NVIDIA Developer Blog: Accelerating Large-Scale Data Analytics with GPU-Native Velox and NVIDIA cuDF](https://developer.nvidia.com/blog/accelerating-large-scale-data-analytics-with-gpu-native-velox-and-nvidia-cudf/).

For general information about this repository, see the [main README](https://github.com/rapidsai/velox-testing/blob/main/README.md).

## Repository Structure and Version Compatibility

Ensure you have the following directory structure:

```
├─ base_directory/
  ├─ velox-testing           # https://github.com/rapidsai/velox-testing
  ├─ presto                  # https://github.com/prestodb/presto
  ├─ velox                   # https://github.com/velox-foundation/velox
```

All three repositories must be checked out as sibling directories. **Important:** Please use compatible commit hashes/branches across these repositories. There is no formal public matrix yet—refer to release notes, this README, and instructions in the dependent repositories for guidance.

## Current Testing Status

**TPC-H** is the primary benchmark suite currently used for testing Presto GPU functionality. The infrastructure supports comprehensive testing including:
- Functional correctness testing
- Performance benchmarking
- CPU vs GPU comparison
- Integration testing with Hive metastore

**TPC-DS** support is also available and under active development.

## Quick Start

### Prerequisites

- Sibling repo checkout (see structure above)
- Docker and docker-compose installed
- NVIDIA GPU, drivers, and compatible CUDA toolkit

### Building and Starting Presto GPU

1. Navigate to the scripts directory:
   ```bash
   cd velox-testing/presto/scripts
   ```

2. Set up your data directory (optional but recommended):
   ```bash
   export PRESTO_DATA_DIR=/path/to/your/benchmark/data
   ```

   Benchmark source data is mounted read-only. To run large-result queries as
   distributed CTAS writes, also select a separate writable scratch directory
   before starting the cluster:

   ```bash
   export PRESTO_CTAS_SCRATCH_DIR=/path/to/writable/benchmark-results
   ```
   > **Tip:** Add this export to your `~/.bashrc` to avoid setting it each time.

3. Build dependencies (first time only):
   ```bash
   ./build_centos_deps_image.sh
   ```
   > **Note:** Only internal team members with credentials can fetch a pre-built image (`./fetch_centos_deps_image.sh`). For most users, building locally is required.

4. Start Presto with GPU workers:
   ```bash
   ./start_native_gpu_presto.sh
   ```

5. Access the Presto web UI at http://localhost:8080

### Running Tests

Run integration test suite:
```bash
cd velox-testing/presto/scripts
./run_integ_test.sh --help              # See all options
./run_integ_test.sh --benchmark-type tpch
```

Or directly via pytest:
```bash
cd velox-testing/presto/testing/integration_tests
pytest tpch_test.py
```

### Running Benchmarks

1. Ensure the Presto GPU instance is running.

2. Set up benchmark tables if needed:
   ```bash
   cd velox-testing/presto/scripts
   ./setup_benchmark_data_and_tables.sh --help  # See all options
   ```

3. **Important:** Run ANALYZE TABLES on CPU Presto first:
   ```bash
   ./analyze_tables.sh
   ```
   > This step is necessary because aggregation for statistics collection is not yet supported on GPU. Collecting statistics improves performance and reduces OOM errors for GPU execution.

4. Run a benchmark. Add `--run-as-ctas-queries` to keep distributed result
   transfer out of the measured query. Workers first write beneath
   `PRESTO_CTAS_SCRATCH_DIR`; after timing, the script combines each result into
   the same `query_results/qN.parquet` layout used by the default mode:

   ```bash
   ./run_benchmark.sh -b tpch -s bench_sf100 --run-as-ctas-queries
   ```

5. For the standard coordinator-returned result mode, run:
   ```bash
   ./run_benchmark.sh --help
   ./run_benchmark.sh --benchmark-type tpch --schema-name <your_schema>
   ```
   > **Note:** The `--schema-name` flag is required to specify your target DB schema for the benchmark.

### Custom Query Sets

The `custom` benchmark type runs your own queries against any existing schema. Put them in a JSON file that maps query IDs to SQL text:

```json
{
  "G00001": "SELECT count(*) FROM my_table",
  "T01": "SELECT my_column, count(*) FROM my_table GROUP BY my_column"
}
```

Query IDs are also used on the command line and in file names: they may contain only letters, digits, `_` and `-`, and must be unique ignoring case. Each value is a single SQL statement that is sent as is, so leave out the trailing semicolon.

```bash
./run_benchmark.sh -b custom --queries-file /path/to/queries.json -s <your_schema>
./run_benchmark.sh -b custom --queries-file /path/to/queries.json -s <your_schema> -q "G00001,T01"
```

Every key of the file is run as one benchmark query, in file order; `-q` selects a comma-separated list of keys. The output files are the same as for the other benchmark types and are written to `benchmark_output/` in the current directory (or to `--output-dir`, in a `--tag` subdirectory if a tag is given): `benchmark_result.json` holds the timings under the `custom` key, and `query_results/<lower-case query ID>.parquet` holds the result of each query. Results are not validated, and `--run-as-ctas-queries` is not supported for this benchmark type.

## Directory Structure

- **`docker/`** - Docker Compose configurations and Dockerfiles for different Presto variants
- **`pbench/`** - Performance benchmarking utilities and TPC-H query definitions
- **`scripts/`** - Shell scripts for building, deploying, and testing Presto
- **`testing/`** - Python-based test framework using pytest
  - `integration_tests/` - Functional correctness tests
  - `performance_benchmarks/` - Performance testing infrastructure
  - `common/` - Shared test utilities and query definitions

## Available Presto Variants

1. **Java Presto** - Pure Java coordinator and workers
   ```bash
   ./start_java_presto.sh
   ```
2. **Native CPU Presto** - Java coordinator with native CPU workers
   ```bash
   ./start_native_cpu_presto.sh
   ```
3. **Native GPU Presto** - Java coordinator with GPU-accelerated native workers
   ```bash
   ./start_native_gpu_presto.sh
   ```

### CPU workers and tuning

From `presto/scripts`, use `./start_native_cpu_presto.sh -w 2 --wait` to start
two CPU workers and wait until their HTTP endpoints and the coordinator agree
that both are active on two consecutive polls. `--wait-timeout 180` changes the
120-second deadline. Worker exits fail the wait immediately. The CPU layout also
supports `--sccache -b worker`; all workers share the image built through worker 0.

A single Docker CPU worker interleaves memory across NUMA nodes. Multiple CPU
workers bind round-robin to CPU-bearing NUMA nodes available to the launching
process. Automatic memory and driver budgets account for workers sharing each
node. Drivers default to available hardware threads per worker, capped at 255;
query memory uses 70% of the worker's system-memory budget and the async data
cache is enabled. Multi-worker memory reserves up to 35GB per worker, capped at
25% of its memory budget so small hosts remain usable.

The same generator supports Slurm: `-g` / `--num-workers-per-node` determines
the local resource split, independently of the total workers across the cluster.
Slurm memory allocations constrain the available RAM. NUMA binding follows
`CLUSTER_CPU_USE_NUMA`; with binding disabled, workers share the host allocation.
As with the existing shared configuration generator, worker hosts should have
matching CPU and memory layouts.

Export these settings before either the Docker launcher or the Slurm launcher
to override CPU tuning. They are reapplied when existing configs are reused:

| Variable | Controls |
| --- | --- |
| `CPU_SYSTEM_MEM_GB` | Worker system-memory budget, within the available per-worker RAM |
| `CPU_QUERY_MEM_GB` | Query-memory budget, at most the system-memory budget |
| `CPU_DRIVERS` | Driver count, 1–255; takes precedence over `--num-drivers` |
| `CPU_ASYNC_DATA_CACHE` | `true` or `false` |
| `CPU_EXCHANGE_BUFFER` | Exchange buffer size, e.g. `512MB` |
| `CPU_SINK_BUFFER` | Sink buffer size, e.g. `512MB` |

For example, tune the exchange buffers with:

```bash
CPU_EXCHANGE_BUFFER=512MB CPU_SINK_BUFFER=512MB \
  ./start_native_cpu_presto.sh -w 2 --wait
```

Without an
explicit buffer override, generated CPU workers retain the template defaults
(currently 1GB) and reused configs retain their existing values. Use
`--overwrite-config` to restore template defaults. Switching worker counts
reconciles single-node execution automatically; it does not require regeneration.

`./stop_presto.sh` stops the detected variant using its existing Compose project
and removes leftover containers with the known coordinator and worker names.

## Benchmark Data

The infrastructure uses Hive-style directory layouts with Parquet files. For TPC-H, the expected structure is:

```
benchmark_data/
└─ tpch/
   ├─ customer/
   ├─ lineitem/
   ├─ nation/
   ├─ orders/
   ├─ part/
   ├─ partsupp/
   ├─ region/
   └─ supplier/
```

Set up the tables with the scripts in `presto/scripts` (run each with `--help` for all options):

- `setup_benchmark_tables.sh` sets up tables on data that already exists, either locally under `PRESTO_DATA_DIR` (`-d`) or in S3 (`-r`, see [Remote Data Sources](#remote-data-sources-aws-s3)). It starts a CPU Presto instance, creates the tables, runs ANALYZE, and stops the instance.
- `setup_benchmark_data_and_tables.sh` first generates the data under `PRESTO_DATA_DIR`, then runs `setup_benchmark_tables.sh` on it.

## Testing Different Scale Factors

There are two common approaches:

1. **Generate new data for your preferred scale factor:**
   ```bash
   cd velox-testing/presto/testing/integration_tests/scripts
   ./generate_test_files.sh --scale-factor 100
   ```
   Then run the tests as shown above.

2. **Switch between pre-generated scale factors with schemas:**
   Register tables for any generated data at any scale factor as a new schema:
   ```bash
   cd velox-testing/presto/scripts
   ./setup_benchmark_data_and_tables.sh --scale-factor 100 --schema-name tpch_sf100
   ./run_integ_test.sh --benchmark-type tpch --schema-name tpch_sf100
   ```
   This allows you to run benchmarks and tests without regenerating data for each scale factor—simply specify the schema name.

## Remote Data Sources (AWS S3)

Benchmarks and integration tests can run directly against Parquet data stored in S3. Only the Hive metastore needs to stay local.

### Prerequisites

Set up AWS S3 credentials. The AWS region is required.

```bash
export AWS_DEFAULT_REGION=us-east-2 # region of your bucket (required)
eval "$(aws configure export-credentials --format env)" # AWS_ACCESS_KEY_ID / SECRET / SESSION_TOKEN
```

### Workflow

1. Set up the tables on the S3 data. Like for local data, this starts a CPU Presto instance, creates the tables, runs ANALYZE, and stops the instance:
   ```bash
   cd velox-testing/presto/scripts
   ./setup_benchmark_tables.sh --help  # See all options
   ./setup_benchmark_tables.sh -b tpch -s tpch_sf100_s3 -r s3://my-bucket/velox/sf100
   ```

2. Start Presto (GPU is shown. CPU works too):
   ```bash
   ./start_native_gpu_presto.sh
   ```

3. Run benchmarks or integration tests against the schema:
   ```bash
   ./run_benchmark.sh  -b tpch -s tpch_sf100_s3
   ./run_integ_test.sh -b tpch -s tpch_sf100_s3
   ```

The scale factor is auto-detected from the `metadata.json` in the remote data directory. Only `s3://` locations are currently supported.

## Configuration

Configuration files for Presto are managed through a template system in:
- `docker/config/template/` - Configuration templates
- `docker/config/params.json` - Parameters for template filling

Configuration is generated automatically when starting Presto or running tests. Manual execution of `generate_presto_config.sh` is rarely needed:
```bash
cd velox-testing/presto/scripts
./generate_presto_config.sh   # Only if making custom template changes
```

## Resources

- [Main Repository README](https://github.com/rapidsai/velox-testing/blob/main/README.md)
- [NVIDIA Blog: GPU-Native Velox and cuDF](https://developer.nvidia.com/blog/accelerating-large-scale-data-analytics-with-gpu-native-velox-and-nvidia-cudf/)
- [Presto Official Documentation](https://prestodb.io/)
- [Velox Documentation](https://velox-foundation.github.io/velox/)

## Contributing

See the [CONTRIBUTING.md](https://github.com/rapidsai/velox-testing/blob/main/CONTRIBUTING.md) in the main repository for contribution guidelines.

## License

See [LICENSE](https://github.com/rapidsai/velox-testing/blob/main/LICENSE) in the main repository.

# Local DataFusion benchmarks

### Generating Benchmarking data

The `dfbench prepare-*` commands generate datasets under `--root` (by default
the repository's
`testdata/`), in a directory whose path records every parameter the dataset was
generated with, in a fixed order:

```
testdata/tpch_parquet/scale_factor=1/max_file_size=134217728/dictionary=pages/sorted=false/
```

`run --dataset` and `compare` take the dataset's directory, absolute or relative
to the current directory, such as the absolute path that each `prepare-*` command
prints when it finishes. That path is the only output on stdout (progress goes to
stderr), so it can be captured:

```shell
# TPC-H (default: --scale-factor 1)
DATASET=$(cargo run -p datafusion-distributed-benchmarks --release -- prepare-tpch)

# TPC-DS (default: --scale-factor 1)
cargo run -p datafusion-distributed-benchmarks --release -- prepare-tpcds

# ClickBench (defaults: --partition-start 0 --partition-end 100)
cargo run -p datafusion-distributed-benchmarks --release -- prepare-clickbench
```

Each table is generated as one ordered stream, split into `<table>/1.parquet`,
`<table>/2.parquet`, ... whenever `--max-file-size` is reached, so the file size
determines how many files a table has and every file covers a contiguous range
of the generation order. TPC-H and TPC-DS accept the same Parquet layout
options:

| Option            | Path key        | Default               | Meaning                                                                                                                                      |
|-------------------|-----------------|-----------------------|----------------------------------------------------------------------------------------------------------------------------------------------|
| `--scale-factor`  | `scale_factor`  | `1`                   | Scale factor. Use a small value such as `0.01` for a cheap smoke generation                                                                  |
| `--max-file-size` | `max_file_size` | `134217728` (128 MiB) | Approximate maximum bytes per file; a file can exceed it by up to one batch                                                                  |
| `--dictionary`    | `dictionary`    | `pages`               | `none` disables Parquet dictionary pages, `pages` keeps them, `arrow` also stores low-cardinality string columns as Arrow `Dictionary` types |
| `--sorted`        | `sorted`        | `false`               | Write Parquet `sorting_columns` metadata for the columns the generator already emits in order                                                |

With `--sorted`, the sort keys declared for each table are listed in
`table_columns` in
`../datasets/src/tpch.rs` and `tpcds.rs`.

`_SUCCESS` is written once every table is complete, and rerunning a `prepare-*`
command for a complete dataset does nothing. Any other non-empty destination,
such as one left by an interrupted run, is rejected: remove it and generate
again.

### Writing datasets to S3

Pass `--root` to a `prepare-*` command to create the dataset path under another
local directory or an S3 prefix:

```shell
cargo run -p datafusion-distributed-benchmarks --release -- prepare-tpch --root s3://my-bucket
cargo run -p datafusion-distributed-benchmarks --release -- prepare-tpcds --root s3://my-bucket
cargo run -p datafusion-distributed-benchmarks --release -- prepare-clickbench --partition-end 1 \
  --root s3://my-bucket
```

TPC-H and TPC-DS stream generated batches directly to Parquet in the
destination. ClickBench uses temporary storage for one partition at a time to
correct its date column.

Parquet generation resolves credentials once using the official AWS SDK
credential chain, including environment credentials, profiles, SSO, and instance
roles. For SSO, sign in and select the profile before generating:

```shell
aws sso login --profile my-profile
export AWS_PROFILE=my-profile
export AWS_REGION=us-east-1 # use your bucket's region
```

The region is read from the environment or selected profile. Credentials must
remain valid for the whole run; the generator does not refresh them.

The destination bucket must already exist. Generation needs list, read and write
access, including multipart upload access.

### Running Benchmarks in single-node mode

After generating the data with the command above, the benchmarks can be run with
the dataset path it printed:

```shell
DATASET=$(cargo run -p datafusion-distributed-benchmarks --release -- prepare-tpch)
cargo run -p datafusion-distributed-benchmarks --release -- run --dataset $DATASET
```

- `--dataset`: Dataset directory, absolute or relative to the current directory. Its
  `<benchmark>_<format>`
  directory selects the queries: `tpch_parquet` runs the TPC-H queries.

### Running benchmarks with local workers

The same command is used for running distributed benchmarks:

```shell
cargo run -p datafusion-distributed-benchmarks --release -- run --workers 8 --dataset $DATASET \
  -c distributed.file_scan_config_bytes_per_partition=16777216
```

- `--workers`: Amount of localhost workers used in the query. They all run in
  the same process and on the same Tokio runtime as the benchmark runner, so a
  profiler like `samply`
  attached to the benchmark process observes both the coordinator and the
  workers on the same threads.
- `--dataset`: Dataset path, as above.
- `-c key=value`: Sets any `datafusion.*` or `distributed.*` config option, and
  can be repeated. These take precedence over the config file.

### Config options

Config options are read from the `.df-bench.yaml` file in the current directory
when present, or from the file given with `--config-path`. It holds flat
`key: value` pairs, applied in file order on top of any `DATAFUSION_*`
environment variables, and `-c key=value` flags are applied last:

```yaml
datafusion.execution.target_partitions: 8
distributed.broadcast_joins: true
```

`distributed.dynamic_plan_remainder_replanning` only takes effect together with
`distributed.dynamic_task_count: true`. Metrics are collected by default, as
`--debug` and dynamic task count read them; set `distributed.collect_metrics: false`
to turn them off.

### Comparing results

```shell
dfbench compare $DATASET@base $DATASET@candidate
dfbench compare base candidate --dataset $DATASET
```

`compare` takes two `dataset[@branch]` states, [prev] then [new]. An omitted
branch defaults to the current branch. With `--dataset`, both positional
arguments remain literal branch names. Each dataset uses the existing
`.results/<branch>/` and `previous.json` layout.

Absolute dataset paths are supported when they follow the same layout.

### Remote worker

The remote benchmark harness uses the `worker` binary in the
`datafusion-distributed-remote-worker` package. It serves Parquet benchmarks:

```shell
cargo build -p datafusion-distributed-remote-worker --release
```

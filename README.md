# Spillway

**Test one Spark setting at a time and verify the output before trusting a speedup.**

[![CI](https://github.com/isaacfrith/spillway/actions/workflows/ci.yml/badge.svg)](https://github.com/isaacfrith/spillway/actions/workflows/ci.yml)

Spillway is a local experiment lab for Apache Spark. Freeze a job and dataset,
predict the effect of one change, then compare the results against both the
parent run and the original baseline. DuckDB independently checks the output.
Spark execution requires operator approval.

## Explore the dashboard

Requires Git, Make, uv, Python 3.12, Node.js 22.12+, npm and Docker Compose v2.
From the repository root:

```sh
make setup
make db
make data-tiny
make dashboard
```

Open [Spillway](http://127.0.0.1:8766/dashboard/). This starts the dashboard
in review mode. Spark can stay offline.

| Page | Try this |
| --- | --- |
| Experiments | Open **Calibration archive** to see a verified baseline and a failed variant. |
| Datasets | Inspect the 10,000-row snapshot or [import CSV or Parquet](docs/local-development.md#import-a-dataset). |
| Jobs | Validate the example to preview row counts, then [register a version](docs/local-development.md#import-a-pyspark-job). |
| Notebook | Review recorded outcomes and evidence in the [experiment log](EXPERIMENTS.md). |

The editor supports a subset of PySpark for grouped counts and sums. Arbitrary
Python files are review-only. Use this lab on a trusted machine: local API
clients can read registered source and preview data.

## Run an experiment

On macOS, stop the review server and check for pending approvals before
starting the single-slot worker. Previously approved jobs can start immediately.

```sh
make up
uv run spillway preflight
make desktop
```

1. Choose **New experiment**, select **Adaptive broadcast join** and an input,
   then **Create baseline**.
2. Choose **New variant**. For example, change the adaptive broadcast threshold
   from `-1` to `10485760` bytes. Record why you expect the change to help
   and the duration reduction you predict.
3. On the variant, choose **Review and run**. Verify the digest and run IDs
   in the macOS prompt. The variant waits for a successful baseline with
   verified output and complete measurements.
4. Open **Performance** to inspect elapsed time, **Graph** for the captured SQL
   plan and **Compare** for metric differences. Views depend on the available
   evidence. The worker commits notebook updates locally.

See [dashboard controls](docs/local-development.md#dashboard), the
[CLI walkthrough](docs/local-development.md#propose-an-experiment) and the
[MCP agent interface](docs/agent.md). `make down` stops services and retains volumes.

## Results and limits

The [calibration baseline](EXPERIMENTS.md) processed 30 million events and spilled 1.54 GB.
Every session summary matched the reference query. The early-cap run failed after
executor heartbeat loss, so the effect of that change remains unknown.
Laptop experiments demonstrate the method;
settings found here may behave differently on production clusters. Concurrent jobs
share resources, a single pair cannot establish variability, and storage memory
cannot establish peak process usage. The [benchmark catalogue](docs/failure-zoo.md)
describes each correctness check. The five-variant, two-slot validation run
is still outstanding.

[Architecture](docs/architecture.md) · [Glossary](GLOSSARY.md) ·
[Roadmap](docs/roadmap.md) · [Contributing](CONTRIBUTING.md)

Inspired by Netflix Engineering’s *Running Apache Spark Experiments in My Sleep
and on a Plane*. Independent project using the
[Kubeflow Spark History Server MCP](https://github.com/kubeflow/mcp-apache-spark-history-server).
Licensed under [Apache 2.0](LICENSE).

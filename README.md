# Spillway

**A controlled experiment lab for Apache Spark performance tuning.**

When a handful of oversized sessions dominate a Spark job, does capping them earlier
reduce spill without changing the output? Spillway starts with that question. The goal
is to test one change at a time, record a prediction before submission and compare
the result with both the parent run and the original baseline.

**[Development status](https://github.com/isaacfrith/spillway/milestones).**
Local cluster checks, deterministic input generation, the [sessionizer](benchmarks/sessionize/)
and full-output validation are available. The local API stores proposals and
lineage, records [operator approval](docs/local-development.md#approve-and-queue-one-run)
and checks isolated worktrees before queueing. The [local worker](docs/local-development.md#local-worker)
supports capacity limits, cancellation, recovery and automatic results collection.
Compare stored results against the parent and original baseline, even when Spark
is offline. The worker commits notebook changes locally. Dispatch is opt-in.
The local worker has completed a live baseline and variant for the adaptive
join. The five-variant, two-slot validation round is still outstanding.

The [Failure Zoo](docs/failure-zoo.md) also includes an adaptive content join
and a small-file export. Each has its own knob catalogue, prediction metric and
independent DuckDB output check.

You can also [import a PySpark transformation](docs/local-development.md#import-a-pyspark-job).
Start in [Datasets](docs/local-development.md#import-a-dataset) to import CSV or
Parquet, inspect a sample and choose a column to group by.
The Jobs page previews grouped counts or supported sums on the selected snapshot,
registers immutable versions and lets you experiment with shuffle partition counts.
General Python programs can be saved for review only.

The [agent interface](docs/agent.md) exposes five MCP tools for inspection,
diagnosis, comparison, proposals and queueing approved runs. `spillway diagnose`
also works without an LLM.

## Try the local lab

Requires Git, Make, uv, Python 3.12 and Docker Compose v2. Run from the repository root.

```sh
make setup check
make up
uv run spillway preflight
make data-tiny
```

Allow Spark a few seconds to register its worker. Inspect the [master](http://localhost:8080)
and [History Server](http://localhost:18080). An empty application list is expected
before the first submission. `make down` stops services and retains volumes.

See [local development](docs/local-development.md) for the
[proposal walkthrough](docs/local-development.md#propose-an-experiment),
dataset sizes and the Kubeflow connection check.

## Experiment board

With Node.js 22.12+ and npm installed, run `make db` and `make dashboard`,
then open [the dashboard](http://127.0.0.1:8766/dashboard/). It serves the
React board and the shared FastAPI application on one local port. Spark can
stay offline. The board includes three read-only calibration runs, live worker
status, stage timings, comparisons, diagnosis and the experiment notebook.
See [dashboard controls](docs/local-development.md#dashboard) for the approval boundary.

On macOS, `make desktop` starts the board with **live one-slot dispatch**.
Check for queued approvals first. Select a proposed variant, choose **Review
and run**, and confirm the exact run or pair in the macOS dialog.

## Experiment workflow

1. Freeze a snapshot and run a baseline. Record skew and disk spill.
2. Propose `session.cap.position: after_window → before_window`. Keep the same cap
   and ordering. A request to change the cap size too becomes a sibling proposal.
3. Have a human approve the exact run specification or a [bounded plan](docs/local-development.md#bounded-plans).
4. Check the output against the [contract](docs/failure-zoo.md), compare stage
   metrics and adaptive plans, then score the prediction in the [lab log](EXPERIMENTS.md).

## Results and limits

The [first baseline](EXPERIMENTS.md) processed 30 million events and spilled 1.54 GB.
Every session summary matched the reference query. The early-cap run failed after
executor heartbeat loss, so the effect of that change remains unknown.
Laptop experiments demonstrate the method;
settings found here may behave differently on production clusters. Concurrent jobs
share resources, a single pair cannot establish variability, and storage memory
cannot establish peak process usage.

[Architecture](docs/architecture.md) · [Glossary](GLOSSARY.md) ·
[Roadmap](docs/roadmap.md) · [Contributing](CONTRIBUTING.md)

Inspired by Netflix Engineering’s *Running Apache Spark Experiments in My Sleep
and on a Plane*. Independent project using the
[Kubeflow Spark History Server MCP](https://github.com/kubeflow/mcp-apache-spark-history-server).
Licensed under [Apache 2.0](LICENSE).

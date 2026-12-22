# Failure Zoo

## FZ-001: oversized viewing sessions

Keep the first 10,000 events per session
ordered by timestamp then unique event ID. Both strategies must produce the same
session features. Validate ties, cap boundaries, duplicates and null handling on
small fixtures, then check event accounting and output equivalence separately
from measured job time.

Start with a completed job showing skew and spill. Calibrate an OOM scenario
separately. Compare disk spill only after validating correctness. In blind evaluation
isolate reference solutions and previous outcomes from the agent. Report runs to fix,
invalid proposals, catalogue gaps and wasted runs alongside the measurements.

## FZ-002: adaptive content join

The [join](../benchmarks/join/job.py) enriches events with genres from a generated
dimension of 10,000 titles. Titles divisible by seven are absent. A left join
must retain these events in the null genre group. The validator computes genre
directly from each content ID and checks group counts, event ID sums and summed
playback positions, including multiplicity.

Static broadcast is disabled in both runs. The [proposal](../configs/join.yaml)
changes `spark.sql.adaptive.autoBroadcastJoinThreshold` from disabled (`-1`)
to 10 MiB. Inspect initial and final plans to establish whether a join changed.
The prediction concerns application duration. A faster run alone cannot identify
the strategy Spark used.

## FZ-003: small-file export

The [export](../benchmarks/files/job.py) selects play events and repartitions by
event ID. The [proposal](../configs/files.yaml) changes `output.partitions` from
256 to 8. The validator reconciles the export against every input event ID,
checks that only play events were retained exactly once and verifies session,
content and playback values. Count actual Parquet files after validation.
Empty partitions and write behaviour can affect the count. A lower file count
does not establish faster reads or writes.

## Prepare a case

With the local API, migrated database and standard snapshot available, choose
one of the following commands. Each creates an unapproved baseline and variant.

```sh
uv run spillway plan prepare configs/join.yaml
uv run spillway plan prepare configs/files.yaml
```

Each example requests one exclusive slot. Review the [plan limits](local-development.md#bounded-plans)
before approval. For individual proposals use `experiment create --benchmark join`
or `--benchmark files` and `variant new --metric duration_ms --reduction 10`
or `--metric output_files --reduction 90`, respectively, alongside the usual
arguments. `validate` accepts the same benchmark selection as `experiment create`.
The default benchmark remains `sessionize`. Agent tuning rules currently cover
only FZ-001. FZ-002 has completed a live single-slot pair. FZ-003 has been
checked with DuckDB fixtures and simulated drivers; live validation is pending.

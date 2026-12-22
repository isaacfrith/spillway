# Measurement policy

Store value, unit, scope, source, aggregation and availability alongside raw
observations. Keep snapshots for offline comparison. Verify missing fields against
native Spark data because upstream summaries can substitute zeros.

| Measurement | Interpretation |
| --- | --- |
| Disk spill (bytes) | Sum task disk spill once per observed attempt; identify retries separately |
| Memory spill (bytes) | Estimated deserialised size, reported separately |
| Task p99/p50 | Within one stage attempt, unavailable for a zero median |
| Failed tasks and stage retries | Counts with attempt identity retained |
| Peak execution memory | Label scope and units; never infer process utilisation |
| Duration (ms) | Spark application attempt duration; primary prediction metric for FZ-002 |
| Shuffle bytes | Secondary evidence with contention recorded |
| Output files | Count of validated Parquet parts in the retained output; FZ-003 uses this count for predictions |

Compare against the parent and original baseline. Classify each metric as comparable,
qualified, incomparable or insufficient data. Record concurrent load and flag single
observations. Score predictions as supported, refuted, inconclusive or invalid
(failed correctness). Separate declared changes, initial plan differences and
adaptive decisions. Retain raw plans before normalising incidental IDs.

`metric_snapshots` stores the application, SQL executions and both stage responses
as JSONB. The collector rejects duplicate stage attempts and requires the two
sources to agree on spill. Skipped stages do not contribute to totals. Retry
counts include observed non-skipped attempts numbered above zero. Operator lists
are extracted from Spark 3.5 formatted adaptive plans. `runtime_broadcasts` is
the net change in broadcast hash join count; it cannot identify individual join
conversions. Incomplete plans produce an unknown value.

The reference baseline is the first baseline proposal by creation time. Overlapping
Spillway dispatch intervals qualify deltas and leave predictions inconclusive.
External cluster workloads are not tracked. Missing values and zero denominators
never yield percentage claims. The prediction threshold is descriptive for a
single pair; repeated trials are required to establish variability.

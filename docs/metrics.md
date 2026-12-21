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
| Duration and shuffle bytes | Secondary evidence with contention recorded |

Compare against the parent and original baseline. Classify each metric as comparable,
qualified, incomparable or insufficient data. Record concurrent load and flag single
observations. Score predictions as supported, refuted, inconclusive or invalid
(failed correctness). Separate declared changes, initial plan differences and
adaptive decisions. Retain raw plans before normalising incidental IDs.

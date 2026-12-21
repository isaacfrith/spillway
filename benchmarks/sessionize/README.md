# FZ-001: ordered session aggregation

The generator supplies non-null events with unique IDs and known session boundaries.
The reference rejects invalid fixtures. The Spark job assumes validated input.
For the earliest 10,000 events per session compute retained count, largest consecutive
gap in milliseconds (null for singletons), sum of event IDs and total payload length.

`after_window` computes rank and lag across the full session. `before_window` first
ranks eight shards per session and keeps at most 10,000 candidates each. A discarded
event already has 10,000 predecessors in its shard, so it cannot be in the session's
first 10,000. The final window and aggregation are shared. The extra shuffle may
outweigh any savings; measure total spill and inspect the executed plans.

Use the same snapshot and settings for both submissions, with separate application
names and fresh output paths on the `outputs` volume. Input files live under
`/data/snapshots/<snapshot>/event_date=*/event_hour=*/*.parquet`. The script is
mounted at `/jobs/sessionize/job.py`. Benchmark runs require explicit human approval.

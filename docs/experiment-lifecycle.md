# Experiment lifecycle

Draft → awaiting approval → approved → queued → submitting → running →
succeeded, failed or cancelled. Record rejection before execution. A changed
specification requires fresh approval, including changes to the prediction.

Freeze the source revision, resolved settings, environment, snapshot, parent,
catalogue version, hypothesis, prediction and limits. Independent siblings can
share one bounded approval. Limit total runs, concurrency, plan duration,
per-run duration and consecutive failures. Stop admission when a budget is exhausted.

Throughput mode permits overlapping runs. Benchmark mode reserves exclusive
Spillway capacity. Both account for driver and executor resources. After a
timeout request cancellation and confirm termination before releasing resources.

Reconcile uncertain submissions using the preassigned application name, live
applications, driver evidence and history. Keep ambiguous cases in
`RECONCILIATION_REQUIRED`. Retry transient collection errors independently.
An OOM remains evidence; any new execution consumes a separate approval allowance.

Track correctness and metric completeness independently. Preserve partial outputs.
One writer regenerates the notebook from committed records, atomically replaces
the file and records local commit status. Publication requires human action.

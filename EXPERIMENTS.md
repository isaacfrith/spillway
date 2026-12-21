# Experiment log

| Run | Parent | Revision | Change vs parent | Prediction | Verdict | Disk spill | Failed tasks | Duration | Correctness | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r001 | — | 52bde23 | Baseline | — | Unavailable | 0 B observed | 0 | 3.474 s | Unavailable | Failed analysis: unix_millis rejected TIMESTAMP_NTZ. Application app-20261221104336-0000. |
| r003 | — | 3b99ec3 | Baseline after UTC fix | — | — | 1,542,270,370 B | 0 | 28.631 s | Passed | All 2,000,000 sessions verified. Application app-20261221104409-0001. |
| r004 | r003 | 3b99ec3 | cap before window | ≥50% less disk spill | Inconclusive | 13,291,237,006 B partial | 117 | 35,756.407 s | Unavailable | Heartbeat loss and shuffle fetch failures; includes retries. Application app-20261221104445-0002. |

## exp001 — local calibration

Run IDs were reserved in baseline/variant pairs. No r002 was submitted after r001 failed.
Spark 3.5.5, UTC, one two-core 512 MiB executor, 1 GiB driver, 32 shuffle partitions,
AQE coalescing disabled, window group limit threshold 10,000. Standard input,
seed 42, payload width 128, cap 10,000. Parquet SHA-256:
`6ef23ad452d75a0a8bb6ab5ca3b86b8bd2bf8e65157ad499a2ced6e25d06f2b0`.

History Server application duration includes interruptions. MCP and REST agreed on
disk spill for all 19 stage records. Baseline stage 3 had task p50 992 ms and p99
1,876 ms (1.89×), below the severe skew threshold. The baseline retained 25,250,000
events. The failed variant's SQL plan contained WindowGroupLimit operators. Its
executor went over 31 minutes without a heartbeat and Spark exhausted shuffle stage
retries. The container timer exceeded both the 30-minute run and three-hour batch
limits in wall time. Cause of the clock gaps is unconfirmed. No performance
comparison or promotion is warranted.

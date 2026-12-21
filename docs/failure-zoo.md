# Failure Zoo

FZ-001 models oversized viewing sessions. Keep the first 10,000 events per session
ordered by timestamp then unique event ID. Both strategies must produce the same
session features. Validate ties, cap boundaries, duplicates and null handling on
small fixtures, then check event accounting and output equivalence separately
from measured job time.

Start with a completed job showing skew and spill. Calibrate an OOM scenario
separately. Compare disk spill only after validating correctness. In blind evaluation
isolate reference solutions and previous outcomes from the agent. Report runs to fix,
invalid proposals, catalogue gaps and wasted runs alongside the measurements.

Future cases: adaptive broadcasts, tiny files, hot-key aggregation, shuffle sizing
and Scala object overhead.

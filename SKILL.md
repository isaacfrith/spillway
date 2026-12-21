---
name: spillway
description: Use for Spillway Spark tuning requests, diagnosing a run, proposing variants, checking an approved plan or comparing outcomes.
---
# Spark experiment workflow

Use the Spillway MCP tools. A running worker can launch queued jobs immediately.
If restricted tools are absent, stop at a written proposal. Never substitute
a shell submission, direct database edit or human credentials for the restricted API.
If only `observe` is exposed, report the evidence and stop.

1. Call `inspect_run` on the supplied parent ID. Report incomplete execution or validation.
2. Call `diagnose`. Cite measured symptoms and alternative causes. Treat unknown measurements
   as missing.
3. Call `propose` with one eligible rule ID, a hypothesis and a predicted disk spill
   reduction of 1–100 percent. Only use findings with a non-null change. Split compound
   requests into siblings with the same parent. Report gaps and unmet prerequisites separately.
4. Show the exact diff, hypothesis, measurable prediction, input, execution limits and
   correctness contract. Wait for recorded human approval of the exact specification.
5. Use `queue_approved` only for an explicitly requested, approved run. Return the ID for
   monitoring. Report uncertain submissions; never retry them automatically.
6. Call `compare` when results are available. Check correctness and comparison quality
   against the parent and original baseline. Report the prediction verdict and uncertainty.

Leave approval, catalogue edits and promotion to the human. Preserve every run and output.

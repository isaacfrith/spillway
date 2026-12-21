---
name: spillway
description: Use for Spillway Spark tuning requests, diagnosing a run, proposing variants, checking an approved plan or comparing outcomes.
---
# Spark experiment workflow

The local CLI supports proposals, inspection and queueing. A running worker can
launch queued jobs immediately. Until a restricted execution client exists, stop at a proposal. Never substitute
a shell submission, direct database edit or human credentials for the restricted API.

1. Check preflight, parent ID, input manifest and catalogue version. Report any missing prerequisite.
2. Cite measured symptoms and possible alternative causes. Treat unknown measurements as missing.
3. Select one eligible catalogue knob per variant. Split compound requests into siblings
   with the same parent. Report a catalogue gap if no rule applies.
4. Show the exact diff, hypothesis, measurable prediction, input, execution limits and
   correctness contract. Wait for recorded human approval of the exact specification.
5. Submit only approved specifications through the restricted client. Return IDs for
   background monitoring. Reconcile interrupted submissions before any retry.
6. Check correctness, comparison quality and the notebook entry. Compare with the parent
   and original baseline. Report the prediction verdict and uncertainty.

Leave approval, catalogue edits and promotion to the human. Preserve every run and output.

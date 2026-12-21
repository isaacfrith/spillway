# Spark experimentation

An experiment investigates a performance problem while preserving a defined result.

## Language

**Experiment**: Related runs investigating one problem on a fixed input snapshot.

**Input snapshot**: Identifiable, fixed data and time window shared by all runs in an experiment.

**Baseline**: The reference run for assessing a change. The original baseline remains fixed; the current baseline is the default parent for new proposals.

**Parent run**: The specific run whose settings a variant inherits.

**Knob**: One approved, independently adjustable parameter.

**Variant**: A proposal that changes exactly one knob relative to its parent.

**Run**: One execution of a baseline or variant. Repeating a variant creates another run.

**Hypothesis**: A proposed explanation for observed behaviour.

**Prediction**: A measurable outcome specified before execution.

**Run specification**: The frozen description of an authorised execution.

**Approval**: Human authorisation for a specific execution or bounded plan.

**Experiment plan**: A set of proposed executions and their resource, time and failure limits.

**Capacity slot**: Permission for one concurrent execution.

**Correctness contract**: Conditions that an output must satisfy to be valid.

**Promotion**: A human decision to select a successful, validated run as the current baseline.

# Agent access and diagnosis

Start the local API as described in [local development](local-development.md).
For a completed worker run, `uv run spillway diagnose "$RUN"` reads stored
measurements and the rules pinned to the experiment's Git revision. Keep that
revision available locally. Historical calibration runs predate the rule file.

## Connect an MCP client

Use the repository's `.venv/bin/spillway-mcp` as the stdio command after
`make setup`, or run `uv run --locked spillway-mcp` from the project root.
Provide the client with a run UUID. The server connects only to the local API on
port 8765 by default (`SPILLWAY_API_PORT` overrides the port). It refuses to start
with `SPILLWAY_OPERATOR_TOKEN` in its environment.
The requesting agent handles language generation; Spillway requires no LLM credentials.

| Tool | Inputs | Effect |
| --- | --- | --- |
| `inspect_run` | Run UUID | Read status, settings and prediction |
| `diagnose` | Run UUID | Evaluate the committed rules against observed data |
| `compare` | Run UUID | Read the two comparisons and prediction verdict |
| `propose` | Run UUID, rule ID, hypothesis, spill reduction percent | Create one unapproved proposal |
| `queue_approved` | Run UUID | Queue a previously approved execution |

The API reevaluates eligibility on every suggestion. The agent supplies a
rule ID; the API derives the exact knob and value. Human review and approval
happen separately in the trusted CLI. A queued job can start immediately.

## Interpreting findings

- A maximum within-stage p99/p50 task duration ratio above 10 suggests skew.
  Test an early cap when the current strategy caps after the window.
- Over 1 GiB of disk spill with observed ratios at or below 10 in all stages
  permits a proposal to raise shuffle partitions to 64 from a lower setting.
  This is a starting hypothesis. It cannot split a single heavy key.
- Three or more net additional broadcast hash joins in a completed adaptive
  execution produce a catalogue gap for the sessionizer. The adaptive broadcast
  threshold is available only in the separate FZ-002 operator catalogue.

Failed, incomplete, overlapping or incorrect runs retain observations. Only
successful, validated runs with complete metrics, positive disk spill and no
recorded overlap qualify for tuning proposals. The human CLI can still propose
other valid single-knob changes for review.

## Blind evaluation

Run `uv run --locked spillway-mcp --blind-run "$RUN"` in the trusted bridge
environment. The agent receives one argument-free `observe` tool that returns
measured symptoms for that run. It cannot obtain rule matches, browse other runs
or submit changes through this interface. Assess its hypothesis separately.

The tool list alone does not isolate a coding agent. For blind evaluation,
give the model access only to this bridge and approved benchmark inputs.
Keep the repository, host shell, direct API, notebook, reference solutions,
operator credentials, PostgreSQL and Docker outside the agent's environment.
The automated tests cover the tool boundary; an LLM benchmark is still pending.

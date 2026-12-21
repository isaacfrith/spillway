# Target architecture

```mermaid
flowchart LR
    CLI --> API[FastAPI]
    UI --> API
    Agent --> MCP[Restricted Spillway MCP] --> API
    API --> DB[(PostgreSQL)]
    Worker --> DB
    Worker --> Driver[PySpark driver] --> Spark
    Spark --> Events[Event logs] --> History[History Server]
    History --> Kubeflow[Kubeflow MCP] --> Collector
    History --> Collector
    Events --> Collector
    Collector --> DB
    DB --> Writer --> Log[EXPERIMENTS.md]
```

The first deployment runs Spark standalone and History Server in Compose. Later,
the API and asyncio worker share typed Python modules and PostgreSQL via SQLAlchemy
and Alembic. Runner, collector, artifact store and correctness validator protocols
isolate external dependencies. Each submission has a separate in-network driver,
application identity and output directory.

The planner resolves typed knobs and checks the input, source revision and catalogue.
The worker verifies the frozen specification again before submission. The agent sees
only a restricted client. A trusted human client grants approvals and promotes runs.
An unrestricted local shell cannot provide this separation.

The planned React UI receives server-sent events. The board shows occupied slots,
variant cards, split proposals and the log. Compare shows deltas, plan changes and
promotion eligibility. Run detail shows stage spill, stragglers, available executor
measurements and evidence for diagnoses.

See [decisions](adr/), [lifecycle](experiment-lifecycle.md) and [metrics](metrics.md).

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

Compose runs Spark standalone, History Server and PostgreSQL. The local proposal
API uses SQLAlchemy and Alembic. Its immutable experiment and specification records
are separate from execution, validation and collection status. The host asyncio
worker runs database and Docker operations in a thread. The runner protocol and planned collector, artifact store and correctness validator protocols
isolate external dependencies. Each submission has a separate in-network driver,
application identity and output directory.

The operator CLI previews a run and submits the reviewed digest with an absolute
deadline. The API recomputes it under a database lock, prepares the pinned Git
checkout and records approval. Queueing and dispatch revalidate the checkout and data.
The scheduler serialises capacity decisions with a PostgreSQL advisory transaction
lock and commits a unique driver name before calling Docker. A lost submission
keeps its reservation until the worker can identify the driver and observe exit.
Approval is restricted by an operator token; host-level agent isolation and
baseline promotion remain future work.

FastAPI serves the built React dashboard at `/dashboard/`. A server-sent event
stream reports the latest 100 runs and occupied slots across all runs. Each
connection reads PostgreSQL every three seconds and releases the connection
between reads. Run detail, comparison, diagnosis and proposals use the shared
API. The archived exp001 observations are bundled separately from worker runs.
The dashboard reports candidates for review; baseline promotion remains manual.

See [decisions](adr/), [lifecycle](experiment-lifecycle.md) and [metrics](metrics.md).

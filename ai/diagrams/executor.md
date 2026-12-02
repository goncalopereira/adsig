# Executor

```mermaid
flowchart LR
    HTTP["HTTP :5001 (api.go, fixed)<br/>POST /runs, /start, /cancel<br/>GET /runs, /runs/{id}, /timeline<br/>/graphql (yours, not built)"]
    Workflows["config/workflows.yaml<br/>Read once at startup"]
    Methods["Executor methods<br/>NewExecutor, Start, Close, CreateRun,<br/>StartRun, CancelRun, GetRun, ListRuns"]
    subgraph Executor["EXECUTOR (yours)"]
        Main["main.go (unlisted)<br/>Environment, startup order, shutdown"]
        Service["service.go (yours)<br/>Start, StartRun, CancelRun, GetRun, ListRuns,<br/>dispatch and result consumer"]
        Scheduler["scheduler.go (given)<br/>NextSteps (pure)"]
    end
    HTTP --> Methods
    Methods <--> Service
    Workflows --> Main
    Main --> Service
    Service --> Scheduler
    Service -->|"SQL"| Postgres["Postgres executor_db<br/>runs, steps<br/>db/init.sql (yours)"]
    Service -->|"Publish"| Commands["LAB_COMMANDS"]
    Results["LAB_RESULTS"] -->|"Consume"| Service
    Service -->|"EnsureBucket only"| Bucket["S3 bucket"]
```

## Interfaces

| Boundary | Direction | Contract |
| --- | --- | --- |
| HTTP `:5001` (mapped to `5002`) | clients → executor | `api.go` is fixed. Paths and responses must not change. Errors map to 404 (not found), 501 (not implemented), and 500 (anything else). |
| Executor methods | api.go → service.go | Names and signatures are fixed: `NewExecutor`, `Start`, `Close`, `CreateRun`, `StartRun`, `CancelRun`, `GetRun`, `ListRuns`. |
| `RunView` and `StepView` | executor → clients | Fixed JSON names and status values: pending, running, completed, failed, cancelled. |
| Postgres | executor only | Schema is yours; the starting runs and steps tables are in `db/init.sql`. Only the executor uses it. |
| NATS publish | executor → drivers | Subject `lab.command.<device>`, JSON `JobCommand`, on `LAB_COMMANDS`. |
| NATS consume | drivers → executor | Subject `lab.result.<device>`, JSON `JobResult`, from `LAB_RESULTS`, with explicit acks. |
| S3 | executor at startup | `EnsureBucket` creates the bucket. Drivers write data; the executor only records `data_ref`. |
| `scheduler.go` | pure function | `NextSteps(steps)` picks what to start. It does no I/O and keeps no state. |
| `workflows.yaml` | read once | `LoadWorkflows` validates it at startup; a broken file stops the process. |

## Process lifecycle

| State | What happens | Exit if it fails |
| --- | --- | --- |
| Config | Reads `DATABASE_URL`, `NATS_URL`, `S3_ENDPOINT`, `S3_BUCKET`, and optionally `WORKFLOWS_FILE` | Yes |
| Workflows | `LoadWorkflows` checks names, duplicates, dependencies, and cycles | Yes |
| Database | `sql.Open` and `Ping` | Yes |
| NATS | `nats.Connect` with unlimited reconnects | Yes, on the first connection |
| Bucket | `EnsureBucket` | Yes |
| Executor start | `NewExecutor` then `Start`: streams, result consumer, dispatch loop, recovery of running runs (`Start` is a TODO) | Yes, if `Start` returns an error |
| Serving | HTTP on `:5001` until the context ends | Yes, on a server error |
| Stopping | SIGINT or SIGTERM: HTTP shutdown with a 5-second limit, then `Close` | No |

As built today: all of the startup works, but `Start` and the dispatch loop are TODOs. `Start` logs "nothing talks to the drivers yet" and returns, so the executor serves requests and never dispatches a step.

## Ownership of state

| State | Owner | Who may change it |
| --- | --- | --- |
| Run status (pending, running, completed, failed, cancelled) | Executor, in Postgres | `StartRun`, `CancelRun`, result handling |
| Step status | Executor, in Postgres | Dispatch (pending to running) and result handling (running to a terminal state) |
| Step `data_ref` | Executor | Only from a result that carries one |
| Physical truth | The instrument's ledger | Only the instrument |
| Measurement data | Object storage | Only the driver, when it stores data |

Two rules follow from this table:

- A result may only change a step that is running. That's the duplicate-result guard, and it belongs in the executor's update, not in the driver.
- Cancelled and finished runs take no further changes. A late result for a cancelled run is ignored by the record, even if the instrument finished the work.

## Boundary decisions to write down

| Decision | Considerations |
| --- | --- |
| Stream creation | The executor creates `LAB_COMMANDS` and `LAB_RESULTS`; the driver should only consume. This is the same question as in the driver section. |
| Dispatch order | Mark running then publish, or publish then mark. Each choice leaves a different stuck state if the process dies between the two. |
| Recovery | On startup, running steps have to be reconciled with the instruments, not just re-dispatched, or a step that's already running will run twice. |
| Partial failure | A failed step currently fails the run, while other devices keep working. Decide whether the run waits for in-flight steps before it's marked failed. |
| Where the schema lives | `db/init.sql` is a starting point. If you need a job or attempt table for dedupe and retries, add it there. |

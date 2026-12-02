# Boundaries

```mermaid
flowchart TB
    Clients["Clients<br/>HTTP (GraphQL later)"]
    subgraph Executor["EXECUTOR services/executor"]
        API["api.go (given)<br/>RunView, StepView"]
        Service["service.go (ours)<br/>stepStates, applyDecision, handleResult"]
        Scheduler["scheduler.go<br/>StepState in, Decision out (given: NextSteps)"]
        Repo["repo.go (ours)<br/>runRow, stepRow"]
        ExNats["nats.go (ours)<br/>results in, commands out"]
        Workflow["workflow.go (given)<br/>StepTemplate, WorkflowSet"]
    end
    Config["config/workflows.yaml (given)"]
    Postgres[("Postgres<br/>runs, steps")]
    Lab["NATS JetStream<br/>LAB_COMMANDS, LAB_RESULTS"]
    subgraph Driver["DRIVER services/driver"]
        DrvNats["nats.go (ours)"]
        Adapter["adapter.go (given)<br/>Serve, handleCommand"]
        Instrument["instrument/instrument.go (given)<br/>Job, Outcome, Execution, Status"]
    end
    S3[("S3 / SeaweedFS")]
    Storage["common/storage (given)<br/>Storage, DataKey, Ref"]
    Messages["common/messages (ours)<br/>JobCommand, JobResult, Status*"]
    Bus["common/bus<br/>Publisher, Consumer"]

    Clients --> API --> Service
    Service --> Scheduler
    Service --> Repo --> Postgres
    Config --> Workflow --> Service
    Service --> ExNats
    ExNats --> Bus
    ExNats --> Lab
    Lab --> DrvNats --> Adapter
    Adapter --> Instrument
    Adapter --> Storage --> S3
    Adapter --> Lab
    Lab --> ExNats
    Scheduler -. "builds JobCommand payload" .-> Messages
    ExNats --> Messages
    Adapter --> Messages
    Service -. "holds Storage, no reads" .-> Storage
```

## Shared entities

| Entity | Owner | Used by | Crosses |
| --- | --- | --- | --- |
| `RunView`, `StepView` | given (`models.go`) | api.go, service.go | HTTP |
| `runRow`, `stepRow` | ours (`repo.go`) | repo.go, service.go | Repo |
| `StepState` | given (`scheduler.go`) | service.go, scheduler.go | Scheduler |
| `Decision`, `StartedStep` | ours (`scheduler.go`) | scheduler.go, service.go | Scheduler |
| `StepTemplate`, `WorkflowSet` | given (`workflow.go`) | service.go, repo.go | Config, repo |
| `messages.JobCommand` | ours (`messages.go`) | scheduler.go, nats.go, adapter.go | Wire |
| `messages.JobResult` | ours (`messages.go`) | adapter.go, nats.go, service.go | Wire |
| `messages.Status*` | ours (`messages.go`), aligned to fixed instrument outcomes | mapper.go, adapter.go | Wire |
| `instrument.Job`, `Outcome`, `Execution`, `Status` | given (`instrument.go`) | adapter.go | Driver |
| `storage.DataKey`, `Storage`, `Ref` | given (`storage.go`) | adapter.go, service.go | S3 |
| `bus.Publisher`, `bus.Consumer` | ours (`bus.go`) | nats.go, adapter.go | Messaging |

## Issues

1. Status vocabulary: `models.go` and `instrument.go` are fixed. `messages.Status*` must align with the instrument outcomes. `StatusDataLost` has no instrument counterpart; it is a driver-level status from the replay path in `adapter.go`. It stays a wire status, mapped only by `stepOutcome`.
2. `JobCommand.Device` repeats the device in the NATS subject.
3. `storage.DataKey` is a layout contract: the driver writes it, and the executor and checks rely on it.
4. `StepTemplate` (config type) reaches the repo through `InsertRun`.
5. `Service` holds `*storage.Storage` but never reads from it.

# File structure

```mermaid
flowchart TB
    HTTP["HTTP / GraphQL<br/>api.go and models.go: given"]
    subgraph Executor["EXECUTOR (yours): services/executor/"]
        Service["service.go (yours)<br/>TODO: Start, StartRun, CancelRun"]
        Scheduler["scheduler.go (given)<br/>NextSteps: pure, working"]
        Workflow["workflow.go (unlisted)<br/>Loads config/workflows"]
        ExecutorMain["main.go, Dockerfile (unlisted)"]
    end
    HTTP --> Executor
    Executor -->|"SQL"| DB["db/init.sql (yours)<br/>Starting point"]
    Executor <-->|"NATS (JetStream)"| Streams["LAB_COMMANDS: lab.command.&gt;<br/>LAB_RESULTS: lab.result.&gt;"]
    subgraph Driver["DRIVER (yours): services/driver/"]
        Adapter["adapter.go (yours)<br/>TODO: Serve"]
        DriverMain["main.go, Dockerfile (unlisted)"]
        Instrument["instrument/instrument.go (fixed)<br/>Run, Status, ledger: do not change"]
        Adapter --> Instrument
    end
    Streams <--> Driver
    Instrument --> Ledger["Ledger: physical truth"]
    subgraph Shared["SHARED / GIVEN"]
        Storage["services/common/storage/storage.go<br/>S3 put/get for plate-reader data"]
        Examples["examples/<br/>Core and JetStream demos"]
        Scripts["scripts/acceptance.sh<br/>scripts/chaos.sh"]
    end
    subgraph Project["PROJECT FILES"]
        Files["README.md, config/workflows.yaml<br/>docker-compose.yml, .dockerignore, go.mod"]
    end
```

## Fixed files

| File | Status | Why |
| --- | --- | --- |
| `services/driver/instrument/instrument.go` | FIXED | The physical instrument. The README says not to change it. |
| `services/executor/api.go` | Fixed contract | Its paths and responses are what acceptance checks use. |
| `services/executor/models.go` | Fixed contract | `RunView` and `StepView` JSON names and status values are checked. |

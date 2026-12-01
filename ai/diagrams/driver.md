# Driver

The driver is the adapter between NATS, the instrument, and object storage. `main.go` owns the process, and `adapter.go` owns the message handling.

```mermaid
flowchart LR
    subgraph Driver["DRIVER PROCESS (one per device)"]
        Main["main.go (unlisted)<br/>Reads WORKER_ID, NATS_URL, S3_*, FAIL/HANG_PCT<br/>Builds Instrument, starts :7000 /status<br/>Connects NATS, traps SIGINT/SIGTERM"]
        Serve["adapter.go: Serve (yours)<br/>Must run until ctx ends"]
        Main -->|"Serve(ctx, inst, nc, st)"| Serve
    end
    Commands["LAB_COMMANDS (work queue)<br/>lab.command.&lt;device&gt;"] -->|"Consume and ack"| Serve
    Serve -->|"Publish"| Results["LAB_RESULTS (limits)<br/>lab.result.&lt;device&gt;"]
    Serve -->|"Go calls"| Instrument["instrument.Run / Status<br/>(fixed, see instrument doc)"]
    Instrument --> Ledger["Ledger on disk<br/>Not read by the driver"]
    Serve -->|"Go calls"| Storage["storage.Put<br/>s3://bucket/key"]
    Executor["Executor"] -->|"Creates bucket"| Storage
    Checks["Checks"] -->|"Read-only"| Main
```

## Interfaces the driver uses

| Boundary | Direction | Contract |
| --- | --- | --- |
| `Serve(ctx, inst, nc, st) error` | main.go → adapter.go | Must run until ctx ends. Returning nil or an error other than `context.Canceled` exits the process with `log.Fatalf`. |
| NATS command | executor → driver | Subject `lab.command.<device>`, JSON `JobCommand`. Consume with explicit ack. |
| NATS result | driver → executor | Subject `lab.result.<device>`, JSON `JobResult`. Publish before acking the command. |
| `instrument.Run(ctx, Job)` | driver → instrument | Outcome and error semantics as in the instrument doc. |
| `storage.Put(ctx, key, data)` | driver → S3 | Returns `s3://bucket/key`. Every call has a 5s timeout and can fail. |
| `/status` on `:7000` | checks → driver | Read-only; not part of the driver's logic. |

## What the process gives you, and what you must not assume

- Configuration is environment-only. Missing `WORKER_ID`, `NATS_URL`, `S3_ENDPOINT`, or `S3_BUCKET` exits at start. `FAIL_PCT + HANG_PCT` above 100 exits.
- Shutdown is by context. SIGTERM cancels ctx, and `Serve` must return `ctx.Err()`. If a future handler has a job in flight, `inst.Run` returns `ctx.Err()` while the instrument keeps working; the handler must leave the command unacked for redelivery.
- The bucket is not the driver's job. The executor creates it at startup (`EnsureBucket`). The driver assumes it exists. If the executor hasn't started, uploads fail.
- The ledger is not the driver's input. The driver should use `Status()` to decide whether a job already ran; it shouldn't read the ledger file.

## Process lifecycle

```mermaid
stateDiagram-v2
    [*] --> Config
    Config --> Instrument: Valid environment
    Instrument --> Connect: Instrument and status started
    Connect --> Serving: NATS connected
    Config --> ExitError: Invalid configuration
    Instrument --> ExitError: Instrument or status startup fails
    Connect --> ExitError: Initial connection fails
    Serving --> ExitError: Serve returns unexpectedly
    Serving --> Stopping: SIGINT or SIGTERM
    Stopping --> Stopped: Serve returns after cancellation
    Stopped --> [*]
    ExitError --> [*]
```

| State | What happens | Failure or exit |
| --- | --- | --- |
| Config | Reads required environment, storage configuration, fault percentages, and durations. | Invalid or missing required values cause a fatal exit. |
| Instrument | `instrument.New` loads the ledger and marks stale running entries hung; `ServeStatus` starts the status server on `:7000`. | Instrument initialization or status server failure causes a fatal exit. |
| Connect | Connects to NATS with unlimited reconnects, one second apart. | The first connection failure is fatal; later disconnects are handled by the NATS client. |
| Serving | `Serve` should run until the context ends. | An error other than `context.Canceled`, or a return before shutdown, is fatal. |
| Stopping | SIGINT or SIGTERM cancels the context. | A normal `Serve` returns `ctx.Err()`. |
| Stopped | The process logs shutdown and closes the NATS connection. | Normal exit. |

The current `Serve` is a TODO: it logs that nothing connects the instrument, waits for `ctx.Done()`, and consumes no commands. The command lifecycle below describes intended behaviour and decisions, not implemented behaviour.

## Command lifecycle (proposed)

```mermaid
flowchart TD
    Queued["Queued<br/>No ack"] -->|"Fetch or redelivery"| Fetched["Fetched<br/>No ack"]
    Fetched --> Valid{"Valid command?"}
    Valid -->|"No"| Dropped["Dropped<br/>Ack"]
    Valid -->|"Yes"| Ours{"For this device?"}
    Ours -->|"No"| Ignored["Ignored<br/>Ack"]
    Ours -->|"Yes"| Reconcile{"Check Status for prior execution"}
    Reconcile -->|"No prior execution"| Running["Run instrument<br/>No ack"]
    Reconcile -->|"Still running or outcome unresolved"| Queued
    Reconcile -->|"Terminal outcome"| Recover["Terminal outcome found<br/>Check whether data is needed"]
    Running -->|"Context ends"| Unknown["Unknown<br/>No ack"]
    Unknown -->|"Redelivery after AckWait"| Queued
    Running -->|"ErrBusy or initial ledger error"| Queued
    Running -->|"Failed outcome"| Publish["Publish result"]
    Running -->|"Completed with data"| Store["Upload data"]
    Running -->|"Completed without data"| Publish
    Store -->|"Success"| Publish
    Store -->|"Failure; no ack"| Queued
    Recover -->|"No data, or data already stored"| Publish
    Recover -->|"Data needed but not recoverable; no ack"| Queued
    Publish -->|"Success"| Reported["Reported<br/>Ack command"]
    Publish -->|"Failure; no ack"| Queued
```

| State | Meaning | Acknowledgement |
| --- | --- | --- |
| Queued | Command is in `LAB_COMMANDS` and has not been acknowledged. | No |
| Fetched | Consumer has received the message and checks its contents and device. | No |
| Dropped | Invalid JSON or a required field is empty. | Ack to prevent repeated delivery. |
| Ignored | Command is for another device. | Ack, as proposed in the conversation. |
| Running | `inst.Run` is waiting for an outcome or context cancellation. | No |
| Unknown | Context ended while physical work may still be running. | No; allow redelivery and reconcile. |
| Stored | A completed job's data upload succeeded. | No; publish the result first. |
| Recover | `Status()` shows a terminal execution for this JobID. Without data: publish the stored outcome. With data: the bytes are not in `Status()`, so hold without ack until a recovery decision exists. | No, until published |
| Reported | The result was published. | Ack only after successful publish. |

| Transition or failure | Handling or decision |
| --- | --- |
| Hung `Run` | Use a deadline; expiry is an unknown outcome, not proof of failure. |
| `ErrBusy` or initial ledger error | Nothing ran; leave the command unacked and retry later. |
| Upload or result publish fails | Do not ack. On redelivery, check `Status()` before deciding whether to run again. |
| Redelivery after an unknown outcome | Reconcile existing executions and the busy state before starting physical work again. How to handle each terminal outcome remains a design decision. |
| Completed data-producing job with lost response or failed upload | `Status()` exposes the hash, not the data bytes. A ledger check alone cannot supply the upload; data recovery must be designed separately. |
| Shutdown during a job | Context cancellation ends the caller's wait, not the instrument's work. Leave the command unacked and reconcile on redelivery. |

## Interface matrices

### Process states against the interfaces

| Process state | Instrument | NATS | Object storage | Effect |
| --- | --- | --- | --- | --- |
| Config | Not built | Not connected | Not connected | Exit 1 on a missing or bad variable |
| Instrument ready | `New` loads the ledger; `Status` served on `:7000` | Not connected | Not connected | Exit 1 if the ledger can't be read |
| Connected | Ready | Connected; reconnects on its own | Ready | Exit 1 if the first connection fails |
| Serving, idle | Ready | Waiting on `lab.command.<device>` | Ready | Runs until the context ends; an early return exits 1 |
| Serving, job in flight | Busy; `Run` blocked | Command fetched, not acked | Used only if the job produces data | As above |
| Stopping | Keeps working on the in-flight job | No new fetches; in-flight command not acked | A pending `Put` is cut off by the context | Exit 0 |

### Command states against the interfaces

| Command state | NATS fetch and ack | `Status()` or `Run` | `Put` | Result publish | Record |
| --- | --- | --- | --- | --- | --- |
| Invalid JSON or missing field | Ack and drop | Not called | Not called | Not published | None; no result is sent, so the step stays `running` |
| Another device's command | Ack and ignore | Not called | Not called | Not published | None |
| Ours, `Status()` lists a terminal execution, no data | Ack after publish | `Status()` only | Not called | Publish the stored outcome | The stored outcome |
| Ours, `Status()` lists a terminal completed execution with data | Not acked | `Status()` only | Not called | Not published | Blocked until a recovery decision exists |
| Ours, `Status()` shows `running` for this JobID | Not acked; redelivered later | `Status()` only | Not called | Not published | None yet |
| Ours, no execution listed | Not acked until done | `Run` with a deadline | Only if data | Only after the outcome is known | Per the outcomes below |
| `Run` returns `ErrBusy` | Not acked; retry later | Busy; nothing ran | Not called | Not published | None |
| `Run` returns `ctx.Err()` | Not acked; redelivered after `AckWait` | Work still running | Not called | Not published | Unknown; not a failure |
| Completed, no data | Ack after publish | Completed | Not called | `completed` | `completed` |
| Completed with data, `Put` succeeds | Ack after publish | Completed | Stored | `completed` with `data_ref` | `completed` with `data_ref` |
| Completed with data, `Put` fails | Not acked | Completed | Failed | Not published | Unknown; the bytes cannot be rebuilt from `Status()` |
| Failed, retryable | Ack after publish | Failed | Not called | `failed`, `retryable` | `pending` |
| Failed, not retryable | Ack after publish | Failed | Not called | `failed` | `failed` |
| Result publish fails | Not acked | Unchanged | Unchanged | Failed | Unknown: the physical outcome exists, the record does not |

### Calls and the rule for each

| Operation | Called when | Rule |
| --- | --- | --- |
| Fetch on `driver-<device>` | Serving, idle | Batches with a one-second wait; returns only when the context ends |
| Ack | After publish, or for a message that must never be retried | Never before the result is published |
| `Status()` | Before every `Run` | Find out whether this JobID already ran |
| `Run(ctx, Job)` | Only when `Status()` lists no execution for this JobID | Give it a deadline; `ErrBusy` and `ctx.Err()` mean different things |
| `Put(ctx, key, data)` | Only when the outcome has data | Key `runs/<run>/steps/<step>/<job>`, the same on every try |
| Publish `lab.result.<device>` | After the outcome is known and any data is stored | Same JSON on a replay of the same JobID |

## Boundary questions to decide and write down

| Question | Considerations |
| --- | --- |
| Who creates the streams? | Choose one owner and consistent stream configuration; the conversation proposes the executor as owner and the driver as consumer. Neither TODO currently implements this. |
| What does a redelivered command do? | The handler must check `Status()` and reconcile an earlier execution rather than blindly running the job again. |
| What is "unknown outcome" for the driver? | A context end may leave work running; `ErrBusy` and an initial ledger error mean this call started nothing. The driver should keep them apart. |
| What happens if the store is down? | The plate reader's data upload fails. The command must not be acked and the result must not say completed with a `data_ref`. Decide whether that case is retried or reported as failed. |

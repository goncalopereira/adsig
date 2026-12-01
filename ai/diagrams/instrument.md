# Instrument

The instrument is a fixed boundary: the driver talks to it only through a small Go interface, and checks read its ledger and status directly.

```mermaid
flowchart LR
    Commands["NATS commands"] --> Serve
    subgraph Driver["DRIVER (yours)"]
        Serve["adapter.go: Serve"]
    end
    subgraph Instrument["INSTRUMENT (fixed)"]
        API["instrument.go<br/>Run(ctx, Job) (Outcome, error)<br/>Status() Status<br/>DeviceID() / Duration() / FailuresRetryable()<br/>ProducesData()"]
        Ledger["Ledger: &lt;device&gt;.jsonl<br/>Physical truth"]
        Status["HTTP :7000 /status<br/>Mapped to host :710x"]
        Chaos["CHAOS_SEED, FAIL_PCT,<br/>HANG_PCT, HANG_DURATION"]
        API --> Ledger
        API --> Status
        Chaos --> API
    end
    Serve -->|"Go calls (the interface)"| API
    Serve -->|"Publishes results"| Results["NATS lab.result.&lt;device&gt;"]
    Ledger --> Checks["Checks"]
    Status --> Checks
```

The driver calls the instrument API; checks use the ledger file and the `/status` side channel rather than the driver's code.

## Interface the driver may use

| Call | Returns | Meaning |
| --- | --- | --- |
| `Run(ctx, Job{JobID, RunID, StepName})` | `Outcome, error` | Does one job and returns when it ends |
| `Status()` | `Status` | What it's doing now, and every execution in the ledger |
| `DeviceID()` | `string` | Used to name subjects and the durable consumer |
| `Duration()`, `FailuresRetryable()`, `ProducesData()` | config | What kind of device this is |

`Outcome` holds `JobID`, `Error`, `Retryable`, and `Data`. `Data` is set only for the plate reader and only on success. It's a 96-well CSV that depends only on the job ID, and its SHA-256 goes in the ledger.

## Lifecycle and state

The terminal states below describe the last execution; after it finishes, the instrument is available for another job. `HungBusy` is a conceptual state: its ledger outcome remains `running` until the hang duration expires.

```mermaid
stateDiagram-v2
    [*] --> Idle: Start or load ledger
    Idle --> Idle: Ledger write fails; return error
    Idle --> Running: Run; record start before work
    Running --> Running: Run while busy; return ErrBusy
    Running --> Completed: Duration passes; complete
    Running --> Failed: Duration passes; fail
    Running --> HungBusy: Fault roll selects hang
    HungBusy --> HungBusy: Run while busy; return ErrBusy
    HungBusy --> Hung: HANG_DURATION passes
    Completed --> Idle: Ready for next job
    Failed --> Idle: Ready for next job
    Hung --> Idle: Ready for next job
    Running --> Hung: Restart; recover running entry
    HungBusy --> Hung: Restart; recover running entry
```

| State | Busy | Ledger outcome | Caller and transition details |
| --- | --- | --- | --- |
| Idle | false | None, or the last terminal outcome | Accepts a new job. If the initial ledger write fails, no work starts and `Run` returns an error. |
| Running | true | `running` | `Run` waits for completion or context cancellation. Further calls return `ErrBusy` without starting work. |
| Completed | false | `completed` | `Run` returns an outcome with nil error; data is present only for a data-producing instrument. |
| Failed | false | `failed` | `Run` returns an outcome with an error message and configured `Retryable` value, with nil Go error. |
| Hung-busy | true | `running` | No reply is sent; the instrument remains busy for `HANG_DURATION`. |
| Hung | false | `hung` | The instrument is available again, but the hung call receives no outcome and waits until its context ends. |

If the caller's context ends in Running or Hung-busy, `Run` returns `ctx.Err()` but the physical work continues. On restart, `loadLedger` marks any persisted `running` entry `hung` with the error "instrument restarted during the job". If writing a terminal outcome fails, the instrument logs the error and `Status()` has the terminal state, but the ledger file may still show `running`.

## Happy path sequence

One job, no faults (`FAIL_PCT=0`, `HANG_PCT=0`). `scripts/acceptance.sh` reads these states from `/status` on ports 7101–7103.

| # | State | `busy` | `current_job_id` | Latest ledger entry | Trigger |
| --- | --- | --- | --- | --- | --- |
| 0 | Idle | false | `""` | none, or the last terminal entry | Start, or previous job finished |
| 1 | Running | true | `<job>` | `running`, no end time | `Run` writes the entry before work starts |
| 2 | Completed | false | `""` | `completed`; plus `data_sha256` for the plate reader | `STEP_DURATION` passes; `Run` returns `Outcome{Error: ""}, nil` |
| 3 | Idle | false | `""` | the `completed` entry | Ready for the next job |

While Running, a second `Run` returns `ErrBusy` and writes nothing. For the plate reader, the driver uploads the bytes to `runs/<run>/steps/<step>/<job>` after state 2; `/status` holds only the hash.

## Types and configuration

| Type | Purpose |
| --- | --- |
| `Job` | `JobID`, `RunID`, and `StepName` supplied to `Run` |
| `Outcome` | Job ID, error message, retryability, and optional measurement data |
| `Execution` | Ledger entry with execution and job IDs, run and step, timestamps, outcome, error, and optional data hash |
| `Status` | Device ID, busy flag, current job ID, and executions |
| `Config` | Device, timing, fault, retryability, data, seed, and ledger settings |

The driver builds `Config` from environment variables:

| Field | Environment variable | Default |
| --- | --- | --- |
| `DeviceID` | `WORKER_ID` | Required |
| `Duration` | `STEP_DURATION` | `2s` |
| `FailPct` | `FAIL_PCT` | `0` |
| `HangPct` | `HANG_PCT` | `0` |
| `HangDuration` | `HANG_DURATION` | `30s` |
| `FailuresRetryable` | `FAILURES_RETRYABLE` | `true` |
| `ProducesData` | `PRODUCES_DATA` | `false` |
| `Seed` | `CHAOS_SEED` | `0` |
| `LedgerDir` | `LEDGER_DIR` | `/ledger` |

## Run's states, and what the driver should conclude

| Situation | What Run returns | What it means | What the driver can conclude |
| --- | --- | --- | --- |
| Job completes | `Outcome{Error: ""}, nil` | Work completed; terminal state recorded in memory | Publish completed after any required data upload |
| Instrument fails | `Outcome{Error, Retryable}, nil` | Work failed; `Retryable` is the instrument's view | Publish failed with retryable |
| Instrument busy | `Outcome{}, error` wrapping `ErrBusy` | Nothing ran | Nothing physical happened; safe to retry later |
| Initial ledger write fails | `Outcome{}, error` | Nothing ran | Nothing physical happened |
| Context ends first | `Outcome{}, ctx.Err()` | Work may still be running | Unknown outcome. Not a failure. |
| Job hangs | No outcome; returns only when context ends | State later becomes hung after `HANG_DURATION` | Blocked until context ends; no outcome is sent |

Two things follow for the driver:

- A future driver must distinguish a context end, when work may still be running, from `ErrBusy` or an initial ledger error, when nothing ran.
- A hung `Run` never returns on its own. The driver has to supply a context with a deadline, or it will block forever.

## Ledger and restart behaviour

- Each execution is written to the ledger before any physical work starts. So a ledger entry exists for every start, and nothing runs without one.
- On restart, the instrument rewrites any running entry as hung with the error "instrument restarted during the job". The driver is not told this; it can only see it through `Status()`.
- Retries of the same step get a new attempt number, so the seeded faults can differ between tries.
- The ledger and `Status()` contain the data hash, not the measurement bytes. Recovering a completed data-producing job after a lost response needs a separate data recovery strategy.

## Interface matrices

### `Run(ctx, Job)` with a new job ID

| State | Busy | `Run` returns | Afterwards | Ledger |
| --- | --- | --- | --- | --- |
| Idle | false | Outcome when the job ends | Terminal state, then Idle | `running`, then the terminal entry |
| Running | true | `ErrBusy` straight away | Unchanged | Nothing written |
| Hung-busy | true | `ErrBusy` straight away | Unchanged | Nothing written |
| Completed, Failed, or Hung | false | Runs the job, as from Idle | Terminal state, then Idle | New entry |
| Restarted (ledger had `running`) | false | Runs the job, as from Idle | Terminal state, then Idle | Old `running` already rewritten as `hung` |
| Idle, initial ledger write fails | false | Error; nothing ran | Idle | Nothing written |

### `Run(ctx, Job)` with a job ID already used

The instrument does not check job IDs. A reused ID is treated as a new job whenever the instrument is idle.

| State | Busy | `Run` | Physical execution | Ledger |
| --- | --- | --- | --- | --- |
| Idle, after `completed`, `failed`, or `hung` for this JobID | false | Runs again | **Yes** | New entry with a higher attempt number |
| Running or Hung-busy for this JobID | true | `ErrBusy` | No | Nothing |

The driver must check `Status()` before calling `Run`.

### `Status()` by state

| State | `busy` | `current_job_id` | Latest execution | Driver use |
| --- | --- | --- | --- | --- |
| Idle | false | `""` | Terminal entry, or none | A listed JobID has already reached an end |
| Running | true | This job | `running`, no end time | In progress; do not start it again |
| Hung-busy | true | This job | `running`, no end time | As Running, but it may never finish |
| Completed | false | `""` | `completed`, with `data_sha256` if it produced data | Report the stored outcome. The data bytes are not here. |
| Failed | false | `""` | `failed`, with the error and `retryable` | Report the stored outcome |
| Hung | false | `""` | `hung`, "instrument hung" | Unknown or failed, per policy |
| Restarted | false | `""` | `hung`, "instrument restarted during the job" | Outcome unknown; the physical work may have finished |

### `Run(ctx, Job)` when the context ends

| State when the call is made, or when the context ends | `Run` returns | Afterwards |
| --- | --- | --- |
| Idle, context already done | `ctx.Err()` | **The job still starts.** The ledger gets `running`, and the instrument is busy until the job ends. `Run` does not check the context first. |
| Running | `ctx.Err()` | Keeps working to its end, then Idle; the ledger gets the terminal entry |
| Hung-busy | `ctx.Err()` | Busy until `HANG_DURATION`, then Idle; the ledger gets `hung` |

A `ctx.Err()` result always means "unknown outcome". Passing an already-cancelled context to `Run` does not prevent the physical job from starting.

## What is not the driver's to decide

- Whether a job fails or hangs. That's decided from the seed, the device, the step, and the attempt count.
- The data. The plate reader's output depends only on the job ID, so the driver can't influence what's stored, only whether it's stored.
- Whether a run is physically done. The ledger decides, and the record must agree with it.

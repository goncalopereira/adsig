# Notes

## Time spent

- Reading the README and codebase: about 2 hours.
- Coding, testing, and chaos runs: about 6 hours.

## AI use

I used AI to challenge decisions, not to write the code. I worked in small red-green-refactor steps, one commit each, so the history shows the order of decisions. The early adapter commits were mostly by hand; later work (cancel, GraphQL, outbox) was reviewed with AI assistance. The decisions and their reasons are mine. AI also drafted parts of this note, which I checked against the code and the results.

## Status

| Part | Status |
| --- | --- |
| Executor messaging (outbox, relay, cancel, retries) | Built, unit tested |
| Driver messaging (ledger replay, hang reporting) | Built, unit tested |
| GraphQL on `/graphql` | Built, mounted, parity tested with HTTP |
| Chaos tooling and verdicts | Built, run on the final code |
| Acceptance check | Passed on the final code, clean stack |

## Topology

- Commands go on `LAB_COMMANDS` (subject per device), results on `LAB_RESULTS`. Both are JetStream streams with explicit acks.
- Each driver has a durable consumer for its device. The executor has one durable consumer on results.
- The driver acks a command after publishing its result. If its instrument is busy, it naks with a 10 s delay, so the command is held, not dropped.
- The executor acks a result after applying it.
- State: Postgres holds runs, steps, attempts, and the outbox. Only the executor writes to it. Measurements go to object storage. The instrument's ledger is the record of what physically ran.
- Gap: drivers send no heartbeat, so the executor cannot tell an idle driver from a disconnected one until a command goes unanswered.

## Why this topology

- **Outbox and relay, not publish inside `StartRun`.** Publishing after the database write can leave a step marked running that never reached a driver. The outbox row is written in the same transaction as the step; a relay publishes it.
- **JetStream, not core request/reply.** Commands survive a driver disconnect.
- **Attempt-scoped job IDs.** Each attempt is `runID-stepName-attempt`. The instrument's job type carries only a `JobID`, and its ledger replays by that ID. Reusing the ID would return the old failure instead of running the device again.
- **Stale results are ignored.** A result carries its attempt; a result for an old attempt matches nothing.
- **Retry wait.** The executor waits `HANG_DURATION` (default 30 s) before a retry, chosen to outlast the default hang. It is a guess, not a guarantee. Safety comes from the driver refusing a command while busy, and from the executor starting a new attempt only after a terminal result.
- Rejected: storing the hang timeout in Postgres. The device never reads it, so it could be wrong without anything noticing.
- Next step: a heartbeat per driver, so the retry waits for the device to report idle instead of guessing.

## Contracts and fixed files

The exercise fixed some files. Changes to them:

| File | Change | Why |
| --- | --- | --- |
| Instrument interface | None | Fixed |
| HTTP API | None | Fixed |
| Models | Added `UpdatedAt` and `RetryAt`, both hidden from JSON | Needed for polling and retry. Does not change HTTP responses. Disclosed. |
| Scheduler | `NextSteps` unchanged; decision logic added | |
| Storage | Added a key layout helper | The checks read it |
| Chaos wrapper | Override file for `ACK_WAIT` and `HANG_DURATION` | Keeps compose unchanged |
| Database schema | Outbox, attempts, retry timer, update triggers | |

## Architecture

```mermaid
flowchart LR
    subgraph IA["Inbound adapters"]
        HTTP["HTTP adapter"]
        GQL["GraphQL adapter"]
        RC["Result consumer adapter"]
    end

    subgraph EXEC["Executor"]
        IP["Inbound port<br/>executor methods"]
        subgraph CORE["Core"]
            SVC["Orchestration"]
            subgraph DOM["Domain"]
                SCH["Scheduler<br/>pure, no I/O"]
            end
        end
        OP["Outbound ports<br/>run and step store, publisher"]
    end

    subgraph OA["Outbound adapters"]
        REPO["Postgres adapter"]
        REL["Outbox relay adapter"]
        NPUB["NATS publisher adapter"]
    end

    PG[("Postgres<br/>runs, steps, outbox")]
    NATS[["NATS JetStream<br/>commands and results"]]

    subgraph DRV["Driver"]
        DRVN["Inbound adapter<br/>NATS consumer"]
        DCORE["Core<br/>replay and hang logic"]
        DOP["Outbound port<br/>instrument"]
        DOA["Outbound adapters<br/>instrument, object store"]
    end

    S3[("S3 / SeaweedFS")]
    DEV["Physical device ledger"]

    HTTP -->|"RunView"| IP
    GQL -->|"RunView"| IP
    RC -->|"JobResult"| IP
    IP --> SVC
    SVC --> SCH
    SVC --> OP
    OP --> REPO
    REPO -->|"SQL"| PG
    REL -->|"reads outbox"| PG
    REL --> NPUB
    NPUB -->|"JobCommand"| NATS
    NATS -->|"command"| DRVN
    DRVN --> DCORE
    DCORE --> DOP
    DOP --> DOA
    DOA --> DEV
    DOA -->|"measurement bytes"| S3
    DCORE -->|"JobResult"| NATS
    NATS -->|"result"| RC
```

Does the design follow the hexagon? Partly.

What holds:

- The scheduler imports nothing. It is pure.
- GraphQL depends on a small service interface, not the concrete executor.
- The repo and NATS code sit behind ports.

What does not:

1. The service core imports database, NATS, and storage packages. Wiring belongs at startup.
2. The core knows the wire format and translates messages itself. Translation belongs at the adapter boundary.
3. The HTTP API depends on the concrete executor, not an interface.
4. Port definitions live in adapter code, not in the core.
5. The driver's core logic sits inside its adapter.

These are known gaps. We ran out of time to move them.

Known limit: the executor holds a storage client that it never uses. A check that a step's data reference exists before marking the step complete would have made storage failures visible in the record. We did not build it.

## Lifecycle

### Step states

```mermaid
stateDiagram-v2
    [*] --> pending: run started
    pending --> running: dispatch (attempt n)
    running --> completed: result completed
    running --> pending: failed or hung, retryable, attempts left
    running --> failed: failed, hung, or data_lost, no retry left
    pending --> cancelled: run cancelled
    running --> cancelled: run cancelled, late result ignored
    completed --> [*]
    failed --> [*]
    cancelled --> [*]
```

A result changes a step only if the step is running and the attempt matches.

### One step, end to end

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Service
    participant DB as Postgres
    participant R as Outbox relay
    participant N as NATS
    participant D as Driver
    participant I as Instrument
    participant O as Object store

    C->>S: StartRun
    S->>DB: run, steps, outbox row (one transaction)
    R->>DB: read unsent outbox row
    R->>N: publish JobCommand
    N->>D: deliver JobCommand
    D->>I: run job
    I-->>D: outcome
    D->>O: store measurement
    D->>N: publish JobResult
    N->>S: deliver JobResult
    S->>DB: update step if running and attempt matches
```

Where it breaks:

- If the driver crashes after storing, but before publishing the result, redelivery replays from the ledger. The replay finds a ledger entry with no stored object, publishes `data_lost`, and fails the step. This is the open bug below.
- `data_lost` is not retryable. Only `failed` and `hung` are.

## GraphQL

- Schema mirrors the HTTP views, with the same status values.
- Enum values are lowercase, so the two interfaces can be compared directly. This departs from GraphQL's usual convention.
- `updatedAt` on a run is the polling marker.
- Runs are not paginated. Left for later.
- Introspection is on. I turned it on while writing this note, during a review of the README. It exposes the schema to anyone who can reach the port, so it should be off outside this exercise.
- Starting a run before the executor is ready returns 500 over HTTP and `FAILED_PRECONDITION` over GraphQL. The HTTP behaviour is kept because the API is fixed.

## What I broke and what changed

Chaos rows ran through the chaos wrapper, each from a full teardown. The ack wait was set to 10 s for these runs, instead of the 5-minute default, so a lost acknowledgement would redeliver within a row. Earlier runs at the default completed without redelivery, so the default did not change those results.

| Row | Verdict | What happened |
| --- | --- | --- |
| Baseline | Not exercised | Clean completion; no fault |
| Executor killed before start | PASS | Stayed pending |
| Executor killed during a step | PASS | Completed |
| Executor disconnected 10 s | PASS | Completed, about 13 s late |
| Three devices disconnected before start | PASS | Completed |
| Liquid handler and incubator disconnected during step | PASS | Completed |
| Plate reader disconnected during step | FAIL | Data lost; run failed |
| Storage down 10 s during read | FAIL | Data lost |
| Executor killed once (seed 7) | PASS | Completed |
| 2 s storage outage during read (seed 11) | FAIL | Data lost |

The three failures are data loss on the driver's write path, not acknowledgement loss. The ack wait did not cause them.

Results led to the configurable ack wait and the chaos verdicts.

## What is not true or not proven

- The plate reader does not keep its data across a disconnect or a storage outage. Three runs failed this way. I ran out of time to fix it. Fix options are under "Possible implementation".
- Retry and hang handling were tested with unit tests only. The chaos tooling cannot inject instrument faults, so they were not exercised on the stack.
- NATS and Postgres faults were not tested.
- Cancel cannot stop a command that was already published.
- A run is not resumed automatically if the executor dies partway through starting it.
- A message that can never be processed is redelivered forever.
- The chaos results used a 10 s ack wait. In production a stuck step can wait up to 5 minutes.
- The acceptance check passed on the final code.

## Possible implementation: keeping plate reader data

Not implemented. Recorded so the fix can be picked up later.

**Cause.** The driver holds a measurement in memory and calls the store. If the store fails, the driver does not ack, and the measurement is gone. On redelivery, replay finds the ledger entry and its checksum but no object, so it reports `data_lost`. Shortening the ack wait does not help, because replay still has nothing to store. The data has to survive until it is stored.

**Options, in the order I would combine them:**

1. **Spool the measurement before storing it.** When a read completes, write the bytes to the driver's ledger volume under the job ID, then store. Replay reads the spool when the object is missing and retries the store. This survives a failed store, a disconnect, and a driver restart. It removes the loss.
2. **Retry the store in-process with backoff,** for example three tries at 1, 2, and 4 seconds. This covers short outages but not long ones, which is why option 1 is needed.
3. **Make `data_lost` retryable for the plate reader only.** A lost read is repeated as a new attempt with a new job ID. This costs a physical read, which the exercise accepts for this device. It is the fallback when the spool is also gone, for example after a wiped volume.

**Decisions needed:** whether a disk write per read is acceptable, and whether re-reading is acceptable as a last resort.

**Tests that would show it works:**

- Storage outage of 10 s during the plate read: the step completes once the store succeeds, and the stored checksum matches the ledger.
- The same on the disconnect row (D2) and the random row with a storage outage (R seed 11).
- A driver restart during the store: the spool is used and no new read happens.
- If option 3 is used: a re-read gets a new job ID and a new attempt.

**Limit.** The spool sits on the driver's own volume. Losing that volume still means a lost measurement, and option 3 covers that only for the plate reader.

## Feedback on the exercise

- The scope was large. Reviewing distributed failure needs a system that can fail, so a smaller build would not have produced the results asked for.
- A more focused scope, such as adapter work without GraphQL, would have left more time for the failure cases that matter.

## AI conversations

Exported conversations are in `ai/`, one per pull request: PR 1 through PR 8. The conversation for PR 9 (this note) is not exported.

Instruments: 
* liquid handler
* incubator
* plate reader

One thing at a time: each one is blocked whilst working

plate reader produces a data file for every read
* input: single read
* output: data file
* can access NATS/Storage

driver: runs next to each instrument and connects to system
* sidecar to communicate for orchestration
* driver = adapter + instrument
* can access NATS/Storage

workflow: DAG of steps
* each step:
** device that runs it: instrument
** previous steps
* DAG means no cycle

executor:
* owns runs: one or many workflows?
* runs' steps
* services the API
* only one allowed to access PG / security policy
* executor main does lots of checks, could be done with linting but we to rerun in memory

1. messaging robust: 
* communication between executor and drivers on both ways
* assume driver to instrument is stable?
* network, process and instrument are not reliable
** NATS fails / connection network fails on either side - local infra
** PG fails / connection network fails - local infra
** S3 connection fails - third party
** drivr fails

* GraphQL
* schema represents a run record, served from executor /graphql same port
* user reads the record through schema, tools also use it to start run and follow state

Adapter Serve	// TODO
Executor Service Start //TODO
Executor service StartRun //TODO
CancelRun	// TODO

First clean domain is adapter, can be unit tested to run command on instrument
Starting with happy path and adding instrument edge cases from interface

focus on reliability, resilience
CI/CD, telemetry, cleaner commits with conventional commits not in scope due to time constraint

Large exercise codebase, closer to real work and true legacy improvements
Required more reading and design upfront so the time to start was delayed
needed engineering constraint to not overengineer and align to MVP as well as building incremental inside out:
instrument is fixed, adapter is bound to instrument, executor has define responsabilities and flow
AI is sometimes opinianated in such a large codebase and ends up suggesting fixes and not just summarising or acting so needs to be constrained not to affect workflow

happy path is the MVP and building around it gives initial interfaces
chaos tool is useful to raise visibility and importance of failure and resiliance

use mock and gotestsum

too much time spent on adapter edge cases before starting executor for a best starting point but took too long

API contract is given so can be used in backend services to prevent duplication into similar classes
if we have StepView and scheduler uses equivalent StepState then Views was not authorised to be used

instrument has no cancel so either cancel before picked up or ignore to prevent scenarios, 
or only cancel on retriable ones

TODO
. **Your topology.** What goes between the executor and the drivers: the
   subjects, and any streams and consumers. Who sends what, who acknowledges
   what, and when. Where each piece of state lives. A diagram is welcome.
2. **Why this topology**, and the decisions that shaped it. For each one, what
   you chose instead of the alternatives, and why.
3. **Your GraphQL schema**, and why it is shaped that way.
4. **What you did to break it, and what happened.** Seeds, commands, what you
   saw. What you changed because of it.
5. **What is still not true**, or not proven. Where the boundary of your work
   is, and whether you drew it on purpose.
6. **How long you spent.**


## GraphQL and HTTP mapping

Both interfaces call the same `Executor` methods, so they return the same data and status values. Each GraphQL operation maps to one HTTP route:

| GraphQL | HTTP | Calls |
| --- | --- | --- |
| `query runs` | `GET /runs` | `Executor.ListRuns` |
| `query run(id)` | `GET /runs/{id}` | `Executor.GetRun` |
| `query workflows` | `GET /workflows` | `LoadWorkflows` |
| `query timeline(runId)` | `GET /runs/{id}/timeline` | `Executor.GetRun`, then offsets |
| `mutation createRun(workflowName)` | `POST /runs` | `LoadWorkflows`, then `Executor.CreateRun` |
| `mutation startRun(id)` | `POST /runs/{id}/start` | `Executor.StartRun` |
| `mutation cancelRun(id)` | `POST /runs/{id}/cancel` | `Executor.CancelRun` |

`GET /health` is not exposed through GraphQL.

Where the two can drift, and how we guard it:

- **Timeline offsets.** The offset logic lives in `api.go`'s `timeline` handler, which is fixed. GraphQL needs the same offsets, so they are written twice. A parity test runs the HTTP route and the GraphQL query for the same run and compares the data.
- **Default workflow and unknown workflow.** The `createRun` handler applies both rules. GraphQL applies them too, and the parity test covers this.
- **Errors.** HTTP returns 404 for a missing run and 400 for an unknown workflow. GraphQL returns the same conditions as errors with codes `NOT_FOUND` and `BAD_REQUEST`. The meaning matches, but the wire form differs.

The rule: the executor's data and status rules live in the core. Each interface only translates. Anything duplicated gets a parity test.

Mounting: `/graphql` is added in `main.go` in front of `api.Routes()`. `api.go` is not changed, since it is a fixed contract.

### Known difference: start before the executor has started

Calling start before `Executor.Start` has run returns different results on the two interfaces:

- HTTP `POST /runs/{id}/start`: 500. `writeError` has no case for `errNotStarted`, so it falls through to the default.
- GraphQL `startRun`: `FAILED_PRECONDITION`.

`api.go` is a fixed contract, so the HTTP side stays as it is. The GraphQL side keeps the code from the roadmap. The parity test `TestParityStartBeforeStart` asserts both results, so the difference is visible in the test suite.

### Tests for the GraphQL layer

- `graphql_test.go`: each operation and error code, through the GraphQL handler, against the executor fake.
- `graphql_parity_test.go`: the same operation through the HTTP route and the GraphQL handler, with the results compared field by field. Covers run, runs, timeline offsets, workflows, createRun with the default and with an unknown name, not-found on start and cancel, and the start and cancel results.

### Open: test the mux

`main.go` builds the outer mux inline, so nothing tests it. The plan is to move the construction into a function, and test that `/graphql` and `/runs` route to the right handler, that an unknown path returns 404, and that a wrong method returns 405. `main.go` would only call the function.

### GraphQL schema: decisions

The schema is in `services/executor/graphql_schema.graphql`. It is a view of the run record, not a second model.

**Why `Run` and `Step` mirror `RunView` and `StepView`.** Scientists already read the record over HTTP, and the record must be the same whichever interface they use. Mirroring the types keeps that true by construction, and the parity tests check it. The alternative was a separate GraphQL model, which would give two records that could disagree.

**Why statuses are lowercase enums.** The HTTP API reports `pending`, `running`, `completed`, `failed`, and `cancelled`. Using the same words means a client can compare the two interfaces without translating. GraphQL enum names are normally uppercase, so this is a deliberate departure.

**Why `Step` exposes `dataRef`.** It is the one place a scientist gets the location of a plate reader's data, as `s3://bucket/key`. The format is fixed by the HTTP API and read by the checks, so it is exposed unchanged rather than split into bucket and key.

**Why `run` and `timeline` are nullable.** A missing run returns `null` with a `NOT_FOUND` error, so the client can tell "no such run" from "the query failed". Errors carry the detail, and data is not invented for a missing run.

**Why mutations return the full `Run`.** A client that starts or cancels a run usually needs the new status and steps in the same response. Returning the run avoids a follow-up query, and it matches what the HTTP routes return.

**How a client follows a run.** `Run.updatedAt` moves whenever the run or any of its steps changes. A client polls `run(id)` and compares `updatedAt` with the last value it saw; if it is unchanged, nothing has happened. The alternative is subscriptions over WebSockets, which the README's scope does not require, so polling is the choice.

`updatedAt` is kept in the database by two triggers in `db/init.sql`: one bumps the run on every run write, and one bumps the parent run on every step insert or update. Triggers cover every write path, so no query has to set it. The trade-off is that the behavior is in the schema, not in Go. The HTTP shape does not change: `RunView.UpdatedAt` is tagged `json:"-"`, and a test checks that the HTTP JSON has no `updatedAt` key.

**Planned changes, not yet made:**

1. Paginate `runs` with `limit` and `offset`. Without it, the list is unbounded.
2. Consider `Run.timeline` as a field, since a scientist moves from a run to its timeline. The offsets are still computed in one place.

**Deliberately not changed:**

- A structured `dataRef`. Extra fields can be added later without breaking the string the checks read.
- Ledger details, such as execution ids and attempts. The executor does not store them, so exposing them would need a new store.

### Hung steps and retries: semantics

Facts from the code and the README:

- A hung job never returns from `Run`. The instrument picks the fault when the job starts, sleeps for `HANG_DURATION`, and writes `hung` to its ledger. It never writes to the `done` channel, so `Run` returns only when the caller's context ends. The driver therefore learns of a hang only from `Status()`, not from `Run`.
- On restart, the ledger survives. `loadLedger` marks any execution still recorded as `running` as `hung`, with the error "instrument restarted during the job". The in-memory busy flag resets.
- The executor never times out a step, so a driver that dies during a hang leaves the step `running`.
- `Outcome.Retryable` is the instrument's view: the liquid handler reports `false` because a part-dispensed plate cannot be dispensed again, and the incubator and plate reader report `true`. The executor ignores it today.
- Replay is keyed on `JobID`. A repeated command returns the earlier outcome, so a retry under the same `JobID` would only return the old failure.

Proposed answers:

1. **Is a hang a failure?** Yes. The step is `failed` on `hung`, and the run fails unless the step is retryable. The record never says `completed` for a hung step.
2. **Does the executor time out a step?** No. The instrument's own `hung` report is the only signal. A timeout would record `failed` while the device is still busy, and the record would describe the step as over before the instrument is free.
3. **Is `JobID` scoped to an attempt?** Yes, as `runID-stepName-attempt`. Within one attempt the replay still deduplicates.
4. **Acceptance check 5.** `acceptance.sh` counts every execution per step, so a retry would fail it. The check only runs on the happy path, where nothing fails and nothing retries, and the README says to set the fault settings to `0` before running it. This is recorded here so the note can say so.

Retry limit: proposed at 3 attempts per step. A non-retryable failure never retries, whatever the limit.

Decisions:

1. **A hang is a failure.** Agreed. A `hung` step fails, and the run fails unless the step is retryable. The record never says `completed` for a hung step.
2. **Recovery from a hang.** Agreed. The instrument knows about the hang itself, and writes it to its ledger. The driver polls its own instrument's `Status()` for the job until the execution is no longer `running`, then reports that outcome and acks. This covers a hang, a failure, and a restart in one mechanism, and uses only the instrument interface. The executor does not time out a step and cannot cancel the device. If the instrument never writes a terminal outcome, the step stays `running`, and the run waits. The record says so honestly. An operator action to end a stuck step is out of the README's scope and is recorded as a limit.
3. **Job schema.** Agreed in part. `messages.JobCommand` gains an `attempt` field, since it is our type. `instrument.Job` is fixed and does not change: the attempt is carried in the `JobID`. The maximum number of attempts stays in the executor, not on the command.
4. **Acceptance check 5.** Accepted. The check counts every attempt, so a retry would fail it. The check is for a clean run, and the README says to set the fault settings to `0` before running it.
5. **Retry limit: 3 attempts per step.** Agreed. A non-retryable failure never retries, whatever the limit.

### Retry decisions (agreed)

- **Status while a retry waits:** `pending`. The status values are fixed, so there is no `retrying`. The run stays `running`.
- **A failed attempt in the record:** `pending` between attempts. `failed` only when attempts run out or the failure is not retryable. The ledger keeps the history of each attempt.
- **Stale results:** a result carries its attempt number. The executor ignores results from attempts that are no longer current.
- **Redelivery:** both durable consumers use `MaxDeliver: -1`, so a command is never dropped. A driver that finds its device busy naks the command with a 10-second delay. A retry waits for the device this way.
- **Limit of 5 minutes (recorded, not changed):** `AckWait` is 5 minutes. A hang longer than that causes JetStream to redeliver the command while the driver is still working. Each redelivery gets `ErrBusy` and is naked again, so no work is lost, but traffic increases. With the default `HANG_DURATION` of 30 seconds this does not happen.
- **Limit: 3 attempts per step**, as a constant in the executor, since `workflows.yaml` is given.

### Retry wait (agreed)

A retryable failure or hang within the limit does not restart at once. The step goes back to `pending` with a `retry_at` time 30 seconds ahead, which matches the default `HANG_DURATION`, so a hung instrument has time to free itself before the retry.

While a step is waiting:

- the step is `pending`, and the run stays `running`
- the scheduler does not see the waiting step, so it is not started early
- the run is not finished on the strength of the wait

When `retry_at` passes, the relay advances the run, which starts the next attempt under a new job ID. A cancelled run cancels the waiting step and never sends it.

The wait is a fixed constant in the executor, not in `workflows.yaml`, which is given.

### Hung steps and retries: status

Implemented, with the commit that added each part:

- **Driver:** a hung or failed job is reported from the instrument's ledger, through a status poll every 250 ms (`1c5f63c`). A hung result carries the instrument's `Retryable` flag (`e079c14`). A restart reports a job that was running as hung, from the ledger.
- **Messages:** `JobCommand` and `JobResult` carry an `attempt`. The job ID is `runID-stepName-attempt`, so a retry is a new job. Results from superseded attempts are ignored (`1c4cda3`).
- **Executor:** attempts are counted in the start statement (`4fc0135`). A retryable failure or hang within the limit of 3 waits 30 seconds, visibly `pending`, with the run `running`, and then starts the next attempt (`7164050`). A failure at the limit, or one that is not retryable, fails the step and the run. A cancelled run never sends a waiting or queued retry.

Verified: unit tests and sqlmock tests, with the full suite passing under `-race` and lint at 0 issues.

Not verified yet: the `make_interval` wait, the `retry_at` guard on the start, `DueRetries`, and the `updated_at` triggers have only been checked against the fake repo and sqlmock. They have not been run against Postgres. The end-to-end check on the Docker stack (`HANG_PCT=100` with a short `HANG_DURATION`, and `INC_FAIL_PCT` with a fixed `CHAOS_SEED`) is still to do.

The acceptance conflict still applies. Check 5 counts every attempt, so it fails if a retry happens. It is only run on a clean stack, with the fault settings at `0`.

### Scenario matrix

Scenarios the system must survive, grouped by the fault that causes them. "Checks" names the acceptance checks that the scenario affects: 1 run completed, 2 all steps completed, 3 dependency order, 4 parallel work overlapped, 5 no step ran twice, 6 record matches instruments, 7 data stored and matches. "Tested by" says how each is covered today. Nothing here has been run against the Docker stack.

**Executor faults** (`chaos.sh kill executor`, `disconnect executor`)

| # | Scenario | Expected record | Checks | Tested by |
| --- | --- | --- | --- | --- |
| E1 | Kill before any start | Run stays `pending` | none | Not tested |
| E2 | Kill after the start commits, before the relay sends | Step `running`; the outbox row is sent on restart; command runs once | 1, 2 | Reasoned, not run |
| E3 | Kill after the publish, before the row is marked published | Row is resent; the driver replays by job ID | 5 | Driver replay unit tested; executor side reasoned |
| E4 | Kill while handling a result, before the ack | Result redelivered; `SetStepResult` may no-op; `advance` runs again | 1, 2 | Partly unit tested |
| E5 | Kill while a retry waits | `retry_at` survives; relay resumes after restart | 1 | Not tested |
| E6 | Disconnect the executor | Results queue in JetStream; relay retries sends after reconnect | 1 | Not tested |
| E7 | Disconnect the executor during a hang | Waits, then applies the reported hang | 1 | Not tested |

**Driver and instrument faults** (`chaos.sh disconnect <driver>`, `FAIL_PCT`, `HANG_PCT`)

| # | Scenario | Expected record | Checks | Tested by |
| --- | --- | --- | --- | --- |
| D1 | Disconnect a driver before a command arrives | Step stays `running` until the driver returns; command redelivered | 1, 2 | Not tested |
| D2 | Disconnect during a job | `Run` continues; result not acked; redelivered on reconnect; replayed without a second run | 5 | Driver replay unit tested; chaos not run |
| D3 | Driver restart during a job | Ledger marks the job `hung`; driver reports from the ledger | 1, 2 | Unit tested |
| D4 | Failure, retryable (incubator, plate reader) | Step waits 30 s, then attempt 2 | 5 (fails by design) | Unit and sqlmock; chaos not run |
| D5 | Failure, not retryable (liquid handler) | Step and run `failed` | 1 | Unit tested |
| D6 | Hang, retryable | Reported from the ledger; wait; attempt 2 | 5 (by design), 1 | Unit tested; chaos not run |
| D7 | Hang, not retryable | Step and run `failed` after the hang | 1 | Unit tested |
| D8 | Hang longer than the 5-minute ack timeout | Redeliveries during the hang, each refused with `ErrBusy` | none | Not tested |
| D9 | Two retries on one step, each with a hang | Attempt 3, or failure at the limit; run may exceed 90 s | 1, 5 | Not tested |

**Storage faults** (`chaos.sh storage-down`)

| # | Scenario | Expected record | Checks | Tested by |
| --- | --- | --- | --- | --- |
| S1 | Storage down when a plate reader completes | `Put` fails; command not acked; on redelivery replay finds the ledger SHA but no object and publishes `data_lost`, so the step fails | 1, 2, 7 | Chaos run: FAIL, as predicted (`results/S1-20261202-182458`). Earlier note wrongly said replay stores the data; replay has no data to store. |
| S2 | Storage down during a replay of a completed job | Recovery fails; redelivered until storage returns | 7 | Partly unit tested |
| S3 | Object missing after completion | `DATA_LOST` published; step fails; not retryable | 1, 7 | Driver unit tested |

**Combined and timing**

| # | Scenario | Expected record | Checks | Tested by |
| --- | --- | --- | --- | --- |
| C1 | Cancel during a hang | Step and run `cancelled`; the late hang result is ignored | none | Unit tested |
| C2 | Cancel during a retry wait | Waiting step cancelled and never sent | none | Unit tested |
| C3 | Two parallel steps on different devices, one fails | The other keeps running; run fails when nothing is running | 4 | Scheduler unit tested |
| C4 | Stale attempt result after a retry starts | Ignored; record unchanged | 5, 6 | Unit tested |
| C5 | Two executors run the relay at once | `SKIP LOCKED` prevents a row being sent twice by the relay | 5 | Not tested |

**What the scripts show**

- `chaos.sh` covers executor, driver network, and storage faults only. The README names NATS and Postgres as unreliable, and neither has a fault in the script, so those scenarios can't be exercised with the given tooling.
- `random` can disconnect the executor, which is the only fault that tests the relay's restart path. `kill` stops the executor without a graceful shutdown, so E2 and E5 are the real tests of the outbox.
- Check 5 fails on any retry, including a successful one, so D4 and D6 fail it by design. The conflict recorded earlier applies to any chaos run with retries on.
- The 90-second timeout in `acceptance.sh` is tight once retries are on. One hang with one retry adds about 60 seconds before the second attempt, and D9 can exceed 90 seconds and fail check 1 although the record is correct.
- The seed for `random` fixes the fault schedule, but instrument faults use `CHAOS_SEED` separately, so a repeat run needs both set.

**Gaps against the README**

- The README requires the executor to survive NATS and Postgres failures, and the given scripts can't break either. Those rows stay untested.
- The README's "what you did to break it" needs a reproduction for each scenario relied on. Only unit tests cover most rows today.
- Check 5 conflicts with retries. Either the note explains why retries are right despite the check, or retries are disabled when that check runs.

### Chaos runs: how they are run, and their gaps

**How runs are made.** `scripts/chaos_run.sh` is the only way chaos is applied. Every fault goes through `scripts/chaos.sh`. `chaos_run.sh <row>` runs one matrix row; `chaos_run.sh all` runs every row the wrapper can drive, for every device, one after another, and writes `results/ALL-<timestamp>/index.md`.

Each row:

1. Tears the stack down (`docker compose down -v --remove-orphans`) and brings it up again (`docker compose up -d --build`).
2. Waits, up to 180 s, until the executor is healthy and has logged that it is ready, each driver has logged that it is ready, and each instrument reports `busy: false`, `fail_pct: 0`, and `hang_pct: 0`. A row that does not become ready is not run.
3. Creates and starts a run, then applies its fault. Each fault lasts 1 to 10 seconds, after readiness.
4. Waits for the run to finish, up to 300 s.
5. Saves the evidence (run, timeline, steps with attempts, outbox, instrument status, executor and driver logs) into `results/<row>-<timestamp>/`.

Rows: E1, E4, E6, D1 and D2 for each of the three devices, S1, and R with seeds 7 and 11.

**Which rows test retries.** None of the `chaos.sh` rows. A retry needs a failed or hung result, and `chaos.sh` can only cause kills, disconnects, and storage outages. Retry is tested only by the unit and sqlmock tests, and end to end only by the instrument fault rows (D4, D6, D9), which the wrapper does not drive.

**Gaps.**

- Nothing has been run against the Docker stack. The wrapper is syntax-checked and the code it drives is unit tested.
- The instrument fault rows (D4 to D7, D9) are not run, because `chaos.sh` cannot inject them and the rule is to use the wrapper only.
- Not in the matrix: E2, E3, E5, E7, D8, C5, S3, and any NATS or Postgres fault. The README names NATS and Postgres as unreliable, and no script breaks either.
- No baseline row. Nothing runs without a fault, so a failure cannot be compared with a healthy stack.
- `E1` is not a true kill-before-start. `chaos.sh kill` restarts the executor at once, so the executor is down only briefly.
- The readiness check matches the log text "ready". A change to that text would make every row time out.
- Expected outcomes are in this file, not in the script. A person compares the evidence with them.
- Only the default workflow is used, and only two random seeds.
- `results/` is untracked, so the evidence is not part of the repository or the PR.

### Adversarial review: findings to decide on

Read-only review of the code against industry practice. Nothing was run against the Docker stack, so each finding is marked as verified by reading or suspected.

**High**

1. **Every transient error waits out the 5-minute ack wait** (verified). Consumers use a 5-minute `AckWait` (`bus.go`), with no delayed nak or backoff for ordinary errors and no progress heartbeat. A driver cut off for 10 s, or an executor killed mid-handling, can leave a step stuck for about 5 minutes. The wrapper's 300 s timeout is the same length, so a recovering row can be reported as `timeout`. Decision needed: a short ack wait, delayed nak on retryable errors, or both.
2. **A storage outage during a plate read can destroy good data** (verified). If `Put` fails, the message is not acked and the measurement exists only in memory. On redelivery, replay finds the ledger entry with a SHA but no stored object, publishes `data_lost`, and the step fails. This contradicts the README and the S1 note, which say re-reading is safe. Decision needed: retry the store in-process before giving up, and whether `data_lost` should be retryable.

**Medium**

3. **`StartRun` is not atomic, and nothing repairs a stuck run** (verified). The run is marked `running` in one transaction and dispatched in another. If the process dies in between, the run stays `running` with every step `pending`, and only a new start call resumes it. Decision needed: a periodic sweep of running runs with nothing in flight.
4. **Bad messages are redelivered forever** (verified). Unprocessable results and commands are neither acked nor terminated, and `MaxDeliver` is unlimited. This can happen after a database reset that leaves NATS data behind. Decision needed: a finite `MaxDeliver` with a dead-letter subject, or `Term` for known-bad messages.
5. **Cancel cannot stop a command already published** (verified). `CancelRun` deletes only unpublished outbox rows. A command already in the stream will still run on the instrument, so the physical record and the API record can diverge. This is recorded as a limit; a stop-before-run check in the driver would narrow it.
6. **Possible lock-order inversion between cancel and step updates** (read only, not reproduced). The trigger that bumps the run on each step write means cancel (run, then steps) and a step result (step, then run) can lock in opposite orders. Fix would be to lock the run row first in every path.
7. **The timeline reflects the executor's view, not the device's** (verified). `started_at` is stamped when the outbox row is written, so a disconnected device appears busy for the whole outage. Each retry overwrites the start time, and a hung attempt's time on the device is lost.

**Low**

8. **The 30-second retry wait is misjustified** (verified). The instrument is already free when the executor learns of a hang, so the wait is dead time. It also adds about 60 seconds to a hang followed by a retry, which exceeds the 90-second acceptance timeout. Decision needed: remove the wait, or justify it with backoff and jitter.
9. **`advanceDue` stops at the first error** (verified). One run whose advance keeps failing starves every later due retry on each tick.
10. **`updated_at` is not monotonic and every step write locks the run row** (verified). The triggers use transaction start time, so a late-committing transaction can write an older value. Every step write also takes the run row lock.
11. **Results and outbox rows are never deleted** (verified). `LAB_RESULTS` has default limits retention, and published outbox rows are kept.
12. **Two clocks decide retry timing** (verified). The Go clock decides whether a step is waiting; the database guard uses `now()`. Clock skew causes polling noise, not unsafe starts.

**Chaos tooling**

13. **No verdicts, so nothing can report a failure** (verified). `chaos_run.sh` always exits 0, and the `all` index records only the run status. Nothing checks dependency order, duplicate executions, or data integrity. E1 asserts nothing and never starts its run.
14. **The random rows barely fire** (verified by re-running the generator). With `--for 10`, seed 7 gives one fault at about 7 s and seed 11 gives one 2-second storage outage that may miss the plate reader's write. With `--for` of 3 or less, no fault fires, and nothing records whether one did.
15. **The readiness check can be wrong** (verified for the first part). Drivers log "ready" before they connect to NATS or create their consumer, so a row can start before its driver can receive. The log-based check may also fail spuriously under `pipefail` (suspected).
16. **Failures are masked** (verified). Start calls are not checked, a timed-out wait falls through and applies the fault anyway, an empty run id is not caught, and HTTP calls have no time limit, so a poll can block well past the timeout while the executor is disconnected.
17. **The `all` index can report the wrong row** (verified). If a row exits before creating its folder, the index picks up an older folder for that row.

**Decisions needed before the next chaos run**

- Ack wait and retry delay (findings 1, 8): these decide whether a 10-second outage recovers in seconds or minutes.
- Storage retry and `data_lost` (finding 2): this is a correctness question for the plate reader, not just a test question.
- Verdicts in the wrapper (finding 13): without them, a result file is not evidence.

### Correction: storage and re-reading

An earlier note said re-reading the plate reader was safe, and that replay would store the data on redelivery. That was wrong. Replay has only the ledger entry, not the measurement, so it cannot store anything. Storage was in the chaos matrix as row S1, but it was not run until later, and the earlier "unit tested" label covered only the replay path, not the outage.

Result: S1 with `ACK_WAIT=10s` and a 10 s storage outage during the plate read gives FAIL. The read step ends `failed` with "completed job's data is missing or does not match the ledger". The run is `failed`, and the other six steps are completed.

This confirms the adversarial review's data-loss finding (high severity). It is a correctness problem, not only a test gap. Open decision: retry the store in-process before giving up, and whether `data_lost` should be retryable.

### Possible implementation: keeping plate reader data

Not implemented. Recorded so the fix can be picked up later. Evidence: S1 and D2 on the plate reader both fail with `data_lost` (see the correction above).

**Why the current code loses data.** The driver holds a measurement in memory, calls `store.Put`, and does not ack if `Put` fails. The measurement is gone when the handler returns. On redelivery, replay finds the ledger entry and its SHA, but there is no object and no data, so it publishes `data_lost`.

**Why only a redelivery delay would not fix it.** Shortening the ack wait or adding a nak delay makes the retry come sooner, but replay still has nothing to store. The data has to survive until it is stored.

**Options, in the order I would combine them:**

1. **Spool the measurement before storing it.** When a read completes, write the bytes to the driver's local ledger directory (`/ledger`, already a volume) under the job ID, then `Put`. Replay reads the spool when the object is missing and retries the `Put`. This survives a failed store, a disconnect, and a driver restart. It is the fix that removes the loss.
2. **Retry the `Put` in-process with backoff.** For example, three tries at 1, 2, and 4 seconds, before the handler gives up. This covers short outages without waiting for redelivery. It does not help a longer outage on its own, which is why option 1 is needed.
3. **Make `data_lost` retryable for the plate reader only.** The plate reader reports `Retryable=true` (per the README), so a lost read can be repeated as a new attempt with a new job ID. This costs a physical read, which the README accepts for this device. It is the fallback when the spool is gone too (for example, a wiped volume).

**What the decision needs.** Whether the local spool is acceptable (it adds a disk write per read), and whether re-reading is acceptable as the last resort (it doubles a read for that step).

**Tests that would show it works:**

- S1 with a 10 s outage during the read: the step completes after the store succeeds, and the stored object's SHA matches the instrument's ledger.
- D2 on the plate reader: the same result.
- A replay after a driver restart during the store: the spool is used and no new read happens.
- A check that a re-read, if option 3 is used, gets a new job ID and a new attempt.

**Limits to record.** The spool is on the driver's local volume, so losing that volume still means a re-read or a lost measurement. Option 3 covers that case only for the plate reader.

### Origin of `data_lost`

`data_lost` is ours. It is not in the first commit (`15d7049`): not in the README, not in the given code, and not in `messages.go`, which we added. The given `adapter.go` was a skeleton with `Serve` only, so the replay path and its `data_lost` branch are our design.

The README asks that the record be true and that `data_ref` point to the stored data. It does not define a `data_lost` status or say what should happen when stored data is missing. That leaves the fix to our design. The S1 and D2 failures come from this design choice, not from a behaviour the exercise requires.

### Chaos matrix results (`chaos_run.sh all`)

Index: `results/ALL-20261202-182833/index.md`. The `ACK_WAIT` used for this run is not recorded, so treat the results as the default unless confirmed otherwise.

| Row | Verdict | Status | Evidence |
| --- | --- | --- | --- |
| B (baseline, no fault) | NOT EXERCISED (expected) | completed | `results/B-20261202-182833` |
| E1 (kill executor before start) | PASS | pending | `results/E1-20261202-182915` |
| E4 (kill executor during a step) | PASS | completed | `results/E4-20261202-182948` |
| E6 (disconnect executor, 10 s) | PASS | completed | `results/E6-20261202-183030` |
| D1 liquid-handler-1 (before start) | PASS | completed | `results/D1-20261202-183125` |
| D1 incubator-1 (before start) | PASS | completed | `results/D1-20261202-183226` |
| D1 plate-reader-1 (before start) | PASS | completed | `results/D1-20261202-183316` |
| D2 liquid-handler-1 (during step) | PASS | completed | `results/D2-20261202-183401` |
| D2 incubator-1 (during step) | PASS | completed | `results/D2-20261202-183458` |
| D2 plate-reader-1 (during read) | FAIL | failed (`data_lost`) | `results/D2-20261202-183549` |
| S1 (storage down, 10 s, during read) | FAIL | failed (`data_lost`) | `results/S1-20261202-183636` |
| R seed 7 (random, 10 s) | PASS | completed | `results/R-20261202-183758` |
| R seed 11 (random, 10 s) | FAIL | failed (`data_lost`) | `results/R-20261202-183841` |

**Reading the results.** The ten passing rows held under every fault they applied. The three failures share one cause: a read that succeeded on the instrument was lost because its data could not be stored. In D2 on the plate reader the disconnect also cut off storage. In R seed 11 the random schedule applied a 2-second storage outage during the read. In every failing row the other steps completed, with one execution and one attempt each.

**What this shows.** The failures are in the data path for the plate reader, not in the messaging, retry, or recovery paths the other rows test. The rows that exercise the retry path were not run (instrument faults are not in `chaos.sh`), so retry is still verified only by unit and sqlmock tests.

**Open.** The fix options are in "Possible implementation: keeping plate reader data" above. Re-running D2 on the plate reader, S1, and R seed 11 after the fix is the test for it.

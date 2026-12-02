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

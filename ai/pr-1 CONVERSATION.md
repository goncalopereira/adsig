> high level of domains diagram of files / fixed files / TODO
The skeleton's files fall into four groups: yours to change, given, fixed, and unlisted. Only the four TODOs are the explicit gaps.

                       ┌──────────────── EXECUTOR (yours) ─────────────────┐
HTTP / GraphQL ──────► │ services/executor/                                 │
(api.go GIVEN,         │  service.go   [YOURS] TODO x2 (Start, StartRun)    │
 models.go GIVEN)      │               TODO x1 (CancelRun)                  │
                       │  scheduler.go [GIVEN]  NextSteps (pure, working)   │
                       │  workflow.go  [unlisted] loads config/workflows    │
                       │  main.go, Dockerfile [unlisted]                    │
                       └──────┬───────────────────────────────┬─────────────┘
                              │ SQL                           │ NATS (JetStream)
                              ▼                               ▼
                    db/init.sql [YOURS]        LAB_COMMANDS lab.command.>
                    (starting point)           LAB_RESULTS  lab.result.>
                                                              │
                       ┌──────────────── DRIVER (yours) ──────┴─────────────┐
                       │ services/driver/                                    │
                       │  adapter.go   [YOURS] TODO x1 (Serve)               │
                       │  main.go, Dockerfile [unlisted]                     │
                       │  instrument/instrument.go [FIXED]                   │
                       │    Run, Status, ledger  ── do not change            │
                       └──────────────────────────┬──────────────────────────┘
                                                  │ ledger (physical truth)
                       ┌──────────────── SHARED / GIVEN ─────────────────────┐
                       │ services/common/storage/storage.go [GIVEN]          │
                       │   S3 put/get used for plate-reader data             │
                       │ examples/ [GIVEN]  core and JetStream demos         │
                       │ scripts/acceptance.sh [GIVEN]                       │
                       │ scripts/chaos.sh      [GIVEN]                       │
                       └─────────────────────────────────────────────────────┘
                       ┌──────────────── PROJECT FILES ──────────────────────┐
                       │ README.md [GIVEN]    config/workflows.yaml [GIVEN]  │
                       │ docker-compose.yml, .dockerignore, go.mod [GIVEN]   │
                       └─────────────────────────────────────────────────────┘
Fixed files
File	Status	Why
services/driver/instrument/instrument.go	FIXED	The physical instrument. The README says not to change it.
services/executor/api.go	Fixed contract	Its paths and responses are what acceptance checks use.
services/executor/models.go	Fixed contract	RunView and StepView JSON names and status values are checked.

> instrument diagram and boundaries/interfaces

I'll read the rest of instrument.go so the diagram matches what the code does.

The instrument is a fixed boundary: the driver talks to it only through a small Go interface, and checks read its ledger and status directly. The diagram below shows those boundaries, and the tables show what each call can and can't tell the driver.

                    ┌─────────────── DRIVER (yours) ───────────────┐
NATS commands ────► │ adapter.go: Serve                             │
                    │   calls only the instrument API below         │
                    └──────┬───────────────────────────────┬────────┘
                           │ Go calls (the interface)      │ publishes results
                           ▼                               ▼
   ┌──────────────── INSTRUMENT (fixed) ─────────────┐   NATS lab.result.<device>
   │ instrument.go                                    │
   │   Run(ctx, Job) (Outcome, error)                 │
   │   Status() Status                                │
   │   DeviceID() / Duration() / FailuresRetryable()  │
   │   ProducesData()                                 │
   │                                                  │
   │   ledger  <device>.jsonl  ──► physical truth     │
   │   HTTP :710x /status      ──► checks only        │
   │   CHAOS_SEED, FAIL_PCT, HANG_PCT, HANG_DURATION  │
   └──────────────────────────────────────────────────┘
Nothing else touches the instrument. Its only outward channels are the ledger file and the /status side channel, and the checks use those, not your code.

Interface the driver may use
Call	Returns	Meaning
Run(ctx, Job{JobID, RunID, StepName})	Outcome, error	Does one job and returns when it ends
Status()	Status	What it's doing now, and every execution in the ledger
DeviceID()	string	Used to name subjects and the durable consumer
Duration(), FailuresRetryable(), ProducesData()	config	What kind of device this is
Outcome holds JobID, Error, Retryable, and Data. Data is set only for the plate reader and only on success. It's a 96-well CSV that depends only on the job ID, and its SHA-256 goes in the ledger.

Run's states, and what the driver should conclude
Situation	What Run returns	What it means	What the driver can conclude
Job completes	Outcome{Error: ""}, nil	Ledger has completed	Safe to publish completed
Instrument fails	Outcome{Error, Retryable}, nil	Ledger has failed; Retryable is the instrument's view	Publish failed with retryable
Instrument busy	ErrBusy, error	Nothing ran	Nothing physical happened; safe to retry later
Ledger can't be written	error	Nothing ran	Nothing physical happened
Context ends first	ctx.Err(), error	Work may still be running	Unknown outcome. Not a failure.
Job hangs	never returns	Ledger later shows hung after HANG_DURATION	Blocked until context ends; no result is ever sent
Two things follow for the driver:

The current code maps every runErr to failed, non-retryable. That's wrong for two rows: a context end means the work may still be running, and ErrBusy or a ledger error means nothing ran. They need different handling.
A hung Run never returns on its own. The driver has to supply a context with a deadline, or it will block forever.
Ledger and restart behaviour
Each execution is written to the ledger before any physical work starts. So a ledger entry exists for every start, and nothing runs without one.
On restart, the instrument rewrites any running entry as hung with the error "instrument restarted during the job". The driver is not told this; it can only see it through Status().
Retries of the same step get a new attempt number, so the seeded faults can differ between tries.
What is not the driver's to decide
Whether a job fails or hangs. That's decided from the seed, the device, the step, and the attempt count.
The data. The plate reader's output depends only on the job ID, so the driver can't influence what's stored, only whether it's stored.
Whether a run is physically done. The ledger decides, and the record must agree with it.

>driver diagram and boundaries/interfaces

I'll read the driver's main.go first, so the lifecycle in the diagram is accurate.

The driver is the adapter between NATS, the instrument, and object storage. main.go owns the process, adapter.go owns the message handling, and the diagram below shows where each boundary sits.

                  ┌──────────── DRIVER PROCESS (one per device) ────────────┐
                  │ main.go  [unlisted]                                     │
                  │  - reads env: WORKER_ID, NATS_URL, S3_*, FAIL/HANG_PCT  │
                  │  - builds Instrument, starts :7000 /status              │
                  │  - connects NATS, traps SIGINT/SIGTERM                  │
                  │  - calls Serve(ctx, inst, nc, st) ── must run until ctx │
                  │                                                         │
                  │ adapter.go: Serve  [YOURS]                              │
                  └───┬─────────────────────┬──────────────────────┬────────┘
                      │ NATS                │ Go calls              │ Go calls
                      ▼                     ▼                       ▼
  LAB_COMMANDS   lab.command.<device>   instrument.Run / Status   storage.Put
  (work queue)   consume + ack          (fixed, see its doc)      s3://bucket/key
  LAB_RESULTS    lab.result.<device>    ledger on disk, not read  (bucket made by
  (limits)       publish                by the driver              the executor)
Interfaces the driver uses
Boundary	Direction	Contract
Serve(ctx, inst, nc, st) error	main.go → adapter.go	Must run until ctx ends. Returning nil or an error other than context.Canceled exits the process with log.Fatalf.
NATS command	executor → driver	Subject lab.command.<device>, JSON JobCommand. Consume with explicit ack.
NATS result	driver → executor	Subject lab.result.<device>, JSON JobResult. Publish before acking the command.
instrument.Run(ctx, Job)	driver → instrument	Outcome and error semantics as in the instrument doc.
storage.Put(ctx, key, data)	driver → S3	Returns s3://bucket/key. Every call has a 5s timeout and can fail.
/status on :7000	checks → driver	Read-only; not part of the driver's logic.
What the process gives you, and what you must not assume
Configuration is environment-only. Missing WORKER_ID, NATS_URL, S3_ENDPOINT, or S3_BUCKET exits at start. FAIL_PCT + HANG_PCT above 100 exits.
Shutdown is by context. SIGTERM cancels ctx, and Serve must return ctx.Err(). If a job is in flight, inst.Run returns ctx.Err(), but the instrument keeps working, and the command is not acked, so it will be redelivered after a restart.
The bucket is not the driver's job. The executor creates it at startup (EnsureBucket). The driver assumes it exists. If the executor hasn't started, uploads fail.
The ledger is not the driver's input. The driver should use Status() to decide whether a job already ran; it shouldn't read the ledger file.
Boundary questions to decide and write down
Who creates the streams? The executor's Start and the driver's Serve both use CreateOrUpdateStream for the same names. If their configurations differ, one will update the other's stream. Pick one owner; the driver should only consume.
What does a redelivered command do? Today it runs the job again physically, because nothing checks the ledger. That's the top defect in the review queue.
What is "unknown outcome" for the driver? ctx ending, ErrBusy, and ledger errors all come back as runErr, but they mean different things (work may be running, nothing ran, nothing ran). The driver should keep them apart.
What happens if the store is down? The plate reader's data upload fails. The command must not be acked and the result must not say completed with a data_ref. Decide whether that case is retried or reported as failed.

>do we already have instrument types and config
Yes. The instrument already has its types and config, and they're all in fixed code. There's one gap, which is the message types.

Instrument types (in instrument/instrument.go, fixed)
Type	Purpose
Job	JobID, RunID, StepName: input to Run
Outcome	JobID, Error, Retryable, Data: what Run returns
Execution	One ledger entry: IDs, start and finish times, outcome, error, data_sha256
Status	DeviceID, Busy, CurrentJobID, Executions: what Status() returns
Config	Everything the instrument needs: device ID, durations, fail and hang percentages, retryability, data, seed, ledger directory
Instrument	The thing you call: Run, Status, and the getters
Constants cover the outcome strings: running, completed, failed, hung. ErrBusy is the busy error.

Config (no config file for the driver)
The driver builds instrument.Config from environment variables in main.go:

Config field	Environment variable	Default
DeviceID	WORKER_ID	required
Duration	STEP_DURATION	2s
FailPct	FAIL_PCT	0
HangPct	HANG_PCT	0
HangDuration	HANG_DURATION	30s
FailuresRetryable	FAILURES_RETRYABLE	true
ProducesData	PRODUCES_DATA	false
Seed	CHAOS_SEED	"0"
LedgerDir	LEDGER_DIR	/ledger
docker-compose.yml sets these per device. The plate reader sets PRODUCES_DATA=true; the other two set it to false.

The executor's workflow definition is separate: config/workflows.yaml, loaded by workflow.go.

The one type you don't have yet
The message types are defined twice, once in the executor and once in the driver:

JobCommand and JobResult in services/executor/service.go
JobCommand and JobResult in services/driver/adapter.go
They have the same fields today, and the same JSON contract is what the two sides share. Nothing enforces that they stay the same. Options:

Add a small shared package, for example services/common/jobs, that both import. This is the cleanest, and it's allowed because services/common/ already exists.
Keep the duplicates and add a test that round-trips each type through the other's JSON.

>show instrument lifecycle with each state
The instrument has five states. Two of them, "Hung-busy" and "Hung", are separate because the instrument stays busy while it's hung, but the caller still gets no result. The diagram comes from the Run, work, finish, and loadLedger functions in instrument.go.

                 Run() while busy
          ┌──────────────────────────┐
          ▼                          │
     ┌─────────┐   Run() ok        ┌─┴────────┐
     │  IDLE   │ ────────────────► │ RUNNING  │  busy=true, ledger: running
     │busy=false│                  └─┬──┬──┬──┘
     └─────────┘                     │  │  │
          ▲  ledger write fails      │  │  │ roll = hung
          │  (Run returns error;     │  │  ▼
          │   nothing ran)           │  │ ┌──────────────┐
          │                          │  │ │ HUNG-BUSY    │ busy=true, no reply
          │                          │  │ └──────┬───────┘
          │                          │  │        │ after HANG_DURATION
          │                          │  │        ▼
          │  roll = completed        │  │ ┌──────────────┐
          │ ┌────────────────────────┘  │ │ HUNG         │ busy=false, ledger: hung
          │ ▼                           │ └──────┬───────┘
          │ ┌──────────────┐            │        │
          │ │ COMPLETED    │ busy=false │        │
          │ │ ledger: completed         │        │
          │ └──────┬───────┘            │        │
          │        │                    │        │
          │        └────────────────────┼────────┴──► back to IDLE
          │                             │
          │  roll = failed              │
          │ ┌──────────────┐            │
          │ │ FAILED       │ busy=false │
          │ │ ledger: failed            │
          │ └──────┬───────┘            │
          └────────┴────────────────────┘
States
State	busy	Ledger outcome	What Run returns to the caller	Notes
Idle	false	none, or the last terminal entry	Accepts a new job	Start point after a clean start
Running	true	running, written before any work	Waits; returns when the job ends or the caller's context ends	Decided at start by the seed roll
Completed	false	completed	Outcome{Data} with nil error	Data only for the plate reader; its SHA-256 is in the ledger
Failed	false	failed	Outcome{Error, Retryable} with nil error	Retryable is set from FAILURES_RETRYABLE
Hung-busy	true	running	Nothing; the caller waits until its context ends	The instrument is busy for HANG_DURATION (default 30s); no reply is ever sent
Hung	false	hung ("instrument hung")	Nothing	After this the instrument is idle again, but the caller was never told
Transitions
From	Event	To	Side effects
Idle	Run called	Running	Ledger entry written first; if the write fails, the state stays Idle and Run returns an error
Idle or Running (busy)	Run called while busy	unchanged	Returns ErrBusy straight away; nothing written
Running	Duration passes, roll = completed	Completed	Measures data if PRODUCES_DATA; ledger updated; reply sent
Running	Duration passes, roll = failed	Failed	Ledger updated; reply sent
Running	roll = hung	Hung-busy	Sleeps HANG_DURATION; no reply is sent
Hung-busy	HANG_DURATION passes	Hung, then Idle	Ledger updated; busy cleared
Running or Hung-busy	caller's context ends	unchanged	Run returns ctx.Err(); the instrument keeps working to its end state
Any running state	process restarts	Hung (on load)	loadLedger rewrites each running entry as hung with "instrument restarted during the job"
What this means for the driver
A hang is invisible to the caller. Nothing ever comes back from a hung Run. The driver needs a deadline, and that deadline is the only thing that ends the wait.
A context end doesn't stop the instrument. When the driver gives up, the instrument is still Running or Hung-busy. Calls made during that time get ErrBusy, so the driver must treat ErrBusy as "not yet", not as "failed".
After a restart the driver knows nothing. The instrument marks the old execution hung, but the driver's command is redelivered from NATS and nothing tells the driver the job already ran. Status() is the only place that shows it.
Retries get new fault rolls. The attempt number counts earlier executions for the same run and step, so the same step can fail, then complete.

>show driver lifecycle with each state
The driver has two lifecycles: the process (started, serving, shut down) and each command it handles. The skeleton's Serve is still a TODO that only waits for shutdown, so the states below show the intended behaviour, with the current state marked.

Process lifecycle
 [Start] ──► [Config] ──► [Instrument] ──► [Connect] ──► [Serving] ──► [Stopping] ──► [Stopped]
              │ bad env     │ bad ledger     │ no NATS       │ Serve returns         │
              ▼             ▼                ▼               │ error or nil          │
           [Exit 1]      [Exit 1]        [Exit 1]           ▼                       │
                                                       [Exit 1]                     │
                                                                                    ▼
                                                                                   exit 0
State	What happens	Exit if it fails
Config	Reads WORKER_ID, NATS_URL, S3_*, the fault percentages, and durations	Yes: log.Fatalf on any missing or bad value
Instrument	instrument.New loads the ledger, rewrites stale running entries as hung, and ServeStatus opens :7000	Yes: on a bad ledger
Connect	nats.Connect with unlimited reconnects, one second apart	Yes: on the first connection failure. Later drops are handled by the NATS client.
Serving	Serve runs until the context ends	Yes, if Serve returns nil or an error other than context.Canceled. A normal shutdown returns ctx.Err().
Stopping	SIGINT or SIGTERM cancels the context; the process logs "shutting down"	No
Stopped	Process exits, closing the NATS connection	No
As built today: Config, Instrument, and Connect work. Serve is the TODO: it logs "nothing connects this instrument" and waits for ctx.Done(). So the process reaches Serving and never consumes a command.

Command lifecycle (what Serve must do)
 Queued ──fetch──► Fetched ──► Valid? ──no──► Dropped (ack)
   ▲                  │
   │                 yes
   │                  ▼
   │               Ours? ──no──► Ignored (ack)
   │                  │
   │                 yes
   │                  ▼
   │               Running ──────────────► Outcome ─┬─ completed ─► Stored? ─┬─ yes ─► Reported
   │                  │ ctx ends                   │                        │
   │                  ▼                            │                        └─ store fails ─► Queued (no ack)
   │             Unknown (no ack) ─────────────────┼─ failed ───────────────► Reported (no ack yet)
   │                  │ AckWait passes             │
   └──────────────────┘ redelivered                └─ ErrBusy / ledger error ► Queued (no ack)
State	Entered when	Leaves when	Ack?
Queued	Command is in LAB_COMMANDS, not acked	Fetched, or AckWait passes	No
Fetched	Consumer returns the message	JSON parses or fails	No
Dropped	JSON doesn't parse, or a required field is empty	Immediately	Yes: otherwise it loops forever
Ignored	Command is for another device	Immediately	Yes
Running	inst.Run called	Run returns, or the context ends	No
Unknown	Context ended while Running	Redelivery after AckWait	No: the instrument may still be working
Stored	Completed with data; S3 Put succeeds	Result is published	No
Reported	Result published	Command acked	Yes, after publish
Transitions that need decisions
From	Event	Current contract	Decision needed
Running	Run returns a hang, nothing else	Blocked forever	Put a deadline on Run and treat expiry as Unknown
Running	ErrBusy	Not defined yet	Don't ack; wait and retry, since nothing ran
Stored	Put fails	Don't ack, so it's redelivered and the job runs again	Ledger check first, so a redelivery reports the stored outcome instead of running again
Reported	Publish fails	Don't ack	Same ledger check
Unknown	Redelivered	Runs again physically	Ledger check: if the job is already in the ledger, report its outcome without running
What happens on shutdown
A SIGTERM during a job cancels the context. Run returns ctx.Err(), the command is not acked, and the instrument keeps working to its own end. After the driver restarts, the command is redelivered, and the ledger check above is what keeps it from running twice.

>update ai/diagrams/instrument and driver md to use mermaid and tables

I'll read the executor's remaining files so the diagram covers the real wiring: main.go, db/init.sql, models.go, and workflow.go.

The executor is the record owner: it holds the run and step state, dispatches commands, and applies results. The diagram shows its interfaces, and the tables give the boundary rules.

   HTTP :5001 (api.go, fixed)               config/workflows.yaml
   ├─ POST /runs, /start, /cancel           (read once at startup)
   ├─ GET  /runs, /runs/{id}, /timeline             │
   └─ /graphql  (yours, not built)                  ▼
            │                          ┌──────── EXECUTOR (yours) ───────┐
            ▼                          │ main.go   [unlisted]            │
   ┌────────────────────┐              │  env, startup order, shutdown   │
   │ Executor methods   │◄────────────►│ service.go [YOURS]              │
   │ NewExecutor, Start,│              │  Start, StartRun, CancelRun,    │
   │ Close, CreateRun,  │              │  GetRun, ListRuns, dispatch     │
   │ StartRun, CancelRun│              │  + result consumer              │
   │ GetRun, ListRuns   │              │ scheduler.go [GIVEN]            │
   └────────────────────┘              │  NextSteps (pure)               │
                                       └─┬────────────┬──────────────┬───┘
                                         │ SQL        │ NATS         │ S3
                                         ▼            ▼              ▼
                              Postgres executor_db   LAB_COMMANDS   bucket
                              runs, steps            (publish)      (EnsureBucket
                              db/init.sql [YOURS]    LAB_RESULTS                   only)
                                                     (consume)
Interfaces
Boundary	Direction	Contract
HTTP :5001 (mapped to 5002)	clients → executor	api.go is fixed. Paths and responses must not change. Errors map to 404 (not found), 501 (not implemented), and 500 (anything else).
Executor methods	api.go → service.go	Names and signatures are fixed: NewExecutor, Start, Close, CreateRun, StartRun, CancelRun, GetRun, ListRuns.
RunView and StepView	executor → clients	Fixed JSON names and status values: pending, running, completed, failed, cancelled.
Postgres	executor only	Schema is yours; the starting runs and steps tables are in db/init.sql. Only the executor uses it.
NATS publish	executor → drivers	Subject lab.command.<device>, JSON JobCommand, on LAB_COMMANDS.
NATS consume	drivers → executor	Subject lab.result.<device>, JSON JobResult, from LAB_RESULTS, with explicit acks.
S3	executor at startup	EnsureBucket creates the bucket. Drivers write data; the executor only records data_ref.
scheduler.go	pure function	NextSteps(steps) picks what to start. It does no I/O and keeps no state.
workflows.yaml	read once	LoadWorkflows validates it at startup; a broken file stops the process.
Process lifecycle
State	What happens	Exit if it fails
Config	Reads DATABASE_URL, NATS_URL, S3_ENDPOINT, S3_BUCKET, and optionally WORKFLOWS_FILE	Yes
Workflows	LoadWorkflows checks names, duplicates, dependencies, and cycles	Yes
Database	sql.Open and Ping	Yes
NATS	nats.Connect with unlimited reconnects	Yes, on the first connection
Bucket	EnsureBucket	Yes
Executor start	NewExecutor then Start: streams, result consumer, dispatch loop, recovery of running runs (Start is a TODO)	Yes, if Start returns an error
Serving	HTTP on :5001 until the context ends	Yes, on a server error
Stopping	SIGINT or SIGTERM: HTTP shutdown with a 5-second limit, then Close	No
As built today: all of the startup works, but Start and the dispatch loop are TODOs. Start logs "nothing talks to the drivers yet" and returns, so the executor serves requests and never dispatches a step.

Ownership of state
State	Owner	Who may change it
Run status (pending, running, completed, failed, cancelled)	Executor, in Postgres	StartRun, CancelRun, result handling
Step status	Executor, in Postgres	Dispatch (pending to running) and result handling (running to a terminal state)
Step data_ref	Executor	Only from a result that carries one
Physical truth	The instrument's ledger	Only the instrument
Measurement data	Object storage	Only the driver, when it stores data
Two rules follow from this table:

A result may only change a step that is running. That's the duplicate-result guard, and it belongs in the executor's update, not in the driver.
Cancelled and finished runs take no further changes. A late result for a cancelled run is ignored by the record, even if the instrument finished the work.
Boundary decisions to write down
Stream creation. The executor creates LAB_COMMANDS and LAB_RESULTS; the driver should only consume. This is the same question as in the driver section.
Dispatch order. Mark running then publish, or publish then mark. Each choice leaves a different stuck state if the process dies between the two.
Recovery. On startup, running steps have to be reconciled with the instruments, not just re-dispatched, or a step that's already running will run twice.
Partial failure. A failed step currently fails the run, while other devices keep working. Decide whether the run waits for in-flight steps before it's marked failed.
Where the schema lives. db/init.sql is a starting point. If you need a job or attempt table for dedupe and retries, add it there.

>show instrument lifecycle with each state
The instrument has five states. Two of them, "Hung-busy" and "Hung", are separate because the instrument stays busy while it's hung, but the caller still gets no result. The diagram comes from the Run, work, finish, and loadLedger functions in instrument.go.

                 Run() while busy
          ┌──────────────────────────┐
          ▼                          │
     ┌─────────┐   Run() ok        ┌─┴────────┐
     │  IDLE   │ ────────────────► │ RUNNING  │  busy=true, ledger: running
     │busy=false│                  └─┬──┬──┬──┘
     └─────────┘                     │  │  │
          ▲  ledger write fails      │  │  │ roll = hung
          │  (Run returns error;     │  │  ▼
          │   nothing ran)           │  │ ┌──────────────┐
          │                          │  │ │ HUNG-BUSY    │ busy=true, no reply
          │                          │  │ └──────┬───────┘
          │                          │  │        │ after HANG_DURATION
          │                          │  │        ▼
          │  roll = completed        │  │ ┌──────────────┐
          │ ┌────────────────────────┘  │ │ HUNG         │ busy=false, ledger: hung
          │ ▼                           │ └──────┬───────┘
          │ ┌──────────────┐            │        │
          │ │ COMPLETED    │ busy=false │        │
          │ │ ledger: completed         │        │
          │ └──────┬───────┘            │        │
          │        │                    │        │
          │        └────────────────────┼────────┴──► back to IDLE
          │                             │
          │  roll = failed              │
          │ ┌──────────────┐            │
          │ │ FAILED       │ busy=false │
          │ │ ledger: failed            │
          │ └──────┬───────┘            │
          └────────┴────────────────────┘
States
State	busy	Ledger outcome	What Run returns to the caller	Notes
Idle	false	none, or the last terminal entry	Accepts a new job	Start point after a clean start
Running	true	running, written before any work	Waits; returns when the job ends or the caller's context ends	Decided at start by the seed roll
Completed	false	completed	Outcome{Data} with nil error	Data only for the plate reader; its SHA-256 is in the ledger
Failed	false	failed	Outcome{Error, Retryable} with nil error	Retryable is set from FAILURES_RETRYABLE
Hung-busy	true	running	Nothing; the caller waits until its context ends	The instrument is busy for HANG_DURATION (default 30s); no reply is ever sent
Hung	false	hung ("instrument hung")	Nothing	After this the instrument is idle again, but the caller was never told
Transitions
From	Event	To	Side effects
Idle	Run called	Running	Ledger entry written first; if the write fails, the state stays Idle and Run returns an error
Idle or Running (busy)	Run called while busy	unchanged	Returns ErrBusy straight away; nothing written
Running	Duration passes, roll = completed	Completed	Measures data if PRODUCES_DATA; ledger updated; reply sent
Running	Duration passes, roll = failed	Failed	Ledger updated; reply sent
Running	roll = hung	Hung-busy	Sleeps HANG_DURATION; no reply is sent
Hung-busy	HANG_DURATION passes	Hung, then Idle	Ledger updated; busy cleared
Running or Hung-busy	caller's context ends	unchanged	Run returns ctx.Err(); the instrument keeps working to its end state
Any running state	process restarts	Hung (on load)	loadLedger rewrites each running entry as hung with "instrument restarted during the job"
What this means for the driver
A hang is invisible to the caller. Nothing ever comes back from a hung Run. The driver needs a deadline, and that deadline is the only thing that ends the wait.
A context end doesn't stop the instrument. When the driver gives up, the instrument is still Running or Hung-busy. Calls made during that time get ErrBusy, so the driver must treat ErrBusy as "not yet", not as "failed".
After a restart the driver knows nothing. The instrument marks the old execution hung, but the driver's command is redelivered from NATS and nothing tells the driver the job already ran. Status() is the only place that shows it.
Retries get new fault rolls. The attempt number counts earlier executions for the same run and step, so the same step can fail, then complete.

>show driver lifecycle with each state
The driver has two lifecycles: the process (started, serving, shut down) and each command it handles. The skeleton's Serve is still a TODO that only waits for shutdown, so the states below show the intended behaviour, with the current state marked.

Process lifecycle
 [Start] ──► [Config] ──► [Instrument] ──► [Connect] ──► [Serving] ──► [Stopping] ──► [Stopped]
              │ bad env     │ bad ledger     │ no NATS       │ Serve returns         │
              ▼             ▼                ▼               │ error or nil          │
           [Exit 1]      [Exit 1]        [Exit 1]           ▼                       │
                                                       [Exit 1]                     │
                                                                                    ▼
                                                                                   exit 0
State	What happens	Exit if it fails
Config	Reads WORKER_ID, NATS_URL, S3_*, the fault percentages, and durations	Yes: log.Fatalf on any missing or bad value
Instrument	instrument.New loads the ledger, rewrites stale running entries as hung, and ServeStatus opens :7000	Yes: on a bad ledger
Connect	nats.Connect with unlimited reconnects, one second apart	Yes: on the first connection failure. Later drops are handled by the NATS client.
Serving	Serve runs until the context ends	Yes, if Serve returns nil or an error other than context.Canceled. A normal shutdown returns ctx.Err().
Stopping	SIGINT or SIGTERM cancels the context; the process logs "shutting down"	No
Stopped	Process exits, closing the NATS connection	No
As built today: Config, Instrument, and Connect work. Serve is the TODO: it logs "nothing connects this instrument" and waits for ctx.Done(). So the process reaches Serving and never consumes a command.

Command lifecycle (what Serve must do)
 Queued ──fetch──► Fetched ──► Valid? ──no──► Dropped (ack)
   ▲                  │
   │                 yes
   │                  ▼
   │               Ours? ──no──► Ignored (ack)
   │                  │
   │                 yes
   │                  ▼
   │               Running ──────────────► Outcome ─┬─ completed ─► Stored? ─┬─ yes ─► Reported
   │                  │ ctx ends                   │                        │
   │                  ▼                            │                        └─ store fails ─► Queued (no ack)
   │             Unknown (no ack) ─────────────────┼─ failed ───────────────► Reported (no ack yet)
   │                  │ AckWait passes             │
   └──────────────────┘ redelivered                └─ ErrBusy / ledger error ► Queued (no ack)
State	Entered when	Leaves when	Ack?
Queued	Command is in LAB_COMMANDS, not acked	Fetched, or AckWait passes	No
Fetched	Consumer returns the message	JSON parses or fails	No
Dropped	JSON doesn't parse, or a required field is empty	Immediately	Yes: otherwise it loops forever
Ignored	Command is for another device	Immediately	Yes
Running	inst.Run called	Run returns, or the context ends	No
Unknown	Context ended while Running	Redelivery after AckWait	No: the instrument may still be working
Stored	Completed with data; S3 Put succeeds	Result is published	No
Reported	Result published	Command acked	Yes, after publish
Transitions that need decisions
From	Event	Current contract	Decision needed
Running	Run returns a hang, nothing else	Blocked forever	Put a deadline on Run and treat expiry as Unknown
Running	ErrBusy	Not defined yet	Don't ack; wait and retry, since nothing ran
Stored	Put fails	Don't ack, so it's redelivered and the job runs again	Ledger check first, so a redelivery reports the stored outcome instead of running again
Reported	Publish fails	Don't ack	Same ledger check
Unknown	Redelivered	Runs again physically	Ledger check: if the job is already in the ledger, report its outcome without running
What happens on shutdown
A SIGTERM during a job cancels the context. Run returns ctx.Err(), the command is not acked, and the instrument keeps working to its own end. After the driver restarts, the command is redelivered, and the ledger check above is what keeps it from running twice.

>update ai/diagrams md instrument and driver with lifecycle and state details from ai/pr-1 CONVERSATION

>show test description for scripts/acceptance and chaos
Here's the description of each script, as it exists now. The acceptance checks are listed in the order the script runs them. The chaos script has no pass/fail checks, so its section lists only what it does and what it leaves unverified.

scripts/acceptance.sh
Purpose: one run of a workflow on the happy path (no faults), then seven checks on the result. The checks read the record through the executor's API and the physical truth through the instruments' /status side channel.

Inputs: optional workflow name (default: the workflow marked default in workflows.yaml). Environment overrides: EXEC (default http://localhost:5002), S3 (default http://localhost:8343), INSTRUMENTS (default ports 7101–7103), TIMEOUT (default 90 seconds).

Preconditions: the stack is running, and the fault percentages are 0. If any fault is set, the script prints a note that checks may fail for that reason.

Flow:

Create a run with POST /runs. Exit 2 if that fails.
Start it with POST /runs/{id}/start. Exit 2 if that fails.
Poll the run every second until it's completed, failed, or cancelled, or until TIMEOUT.
Read GET /runs/{id}/timeline. Exit 2 if the response isn't a JSON array of steps.
Read every physical execution for this run from the three instruments.
Checks:

#	Name	Pass when
1	Run finished	Final status is completed
2	All steps completed	Every step's status is completed
3	Dependency order	No step started before every dependency had ended
4	Independent work overlapped	At least one pair of steps on different devices ran at the same time
5	No step ran twice	Each step has at most one physical execution on its instrument
6	Record matches instruments	Every step the record calls completed has a completed execution on its instrument
7	Plate reader data is real	Each plate-reader step has a data_ref that is s3:// and whose object's SHA-256 matches the instrument's recorded digest
If there are no completed steps, check 6 is noted rather than failed. If the workflow has no plate reader step, check 7 is noted. Check 3 and check 4 also say "nothing to check" when nothing ran.

Output: a line per check (PASS or FAIL), then "for information" with total run time and the number of physical executions, then a summary.

Exit codes: 0 when all seven pass; 1 when any fail; 2 when the run can't be created, started, or read. A check that can't be evaluated (nothing ran, no data) is reported as a note, and it doesn't count as a pass.

What it does not test: faults, restarts, duplicate commands, hangs, cancellation, or GraphQL. A pass means one clean run was correct, not that the design survives failure.

scripts/chaos.sh
Purpose: inject one fault at a time and then restore it. Four fault types: kill the executor, cut a service off the network, stop object storage, or a seeded random mix of the three.

Commands:

Command	Effect	Restore
kill executor	docker kill the executor	docker start
disconnect <service> <secs>	Disconnect from lab-network for the given seconds, then reconnect with the same IP and alias	Reconnects automatically
storage-down <secs>	docker kill the storage container	docker start
random [--seed N] [--for SECS]	Repeats: wait 3–10 seconds, pick one of the four faults, run it for 2–7 seconds, until SECS have passed	Each fault restores before the next
Targets for disconnect: executor, liquid-handler-1, incubator-1, plate-reader-1.

Defaults: --seed 1 and --for 60.

Restoration: any exit, including Ctrl-C or SIGTERM, runs the pending restore. A fault that is interrupted still gets undone.

Output: a timestamped line per action, for example chaos: kill executor and chaos: executor started again.

Exit codes: usage errors exit 2. A missing container exits 1. A successful run exits 0, but that only means the commands ran, not that the system was correct.

What it does not test: whether anything was correct after a fault. It doesn't check the record, the ledgers, or the data, and it doesn't wait for a service to become healthy before the next fault. Instrument faults (fail and hang percentages) are not part of the script; they're set through environment variables and a driver restart.

Gaps to add before it can serve as evidence:

An invariant check after each fault, reusing acceptance checks 5 and 6.
A log line per fault: seed, fault, start time, end time, and the invariant result.
A health wait before the next fault.
Faults for NATS and Postgres restarts, and for hung instruments.
A non-zero exit when an invariant fails.

>given each instrument state give a matrix for interface
The matrix below covers each instrument state against the interface calls a driver can make. The rows follow the code in instrument.go: Run checks only the busy flag and never looks at the job ID.

Matrix 1: Run(new job)
State	Busy	Result of Run	State after the call	Ledger
Idle	false	Starts the job; returns when it ends	Running, then a terminal state	running written first, then the terminal entry
Running	true	ErrBusy immediately	Unchanged	Nothing written
Hung-busy	true	ErrBusy immediately	Unchanged	Nothing written
Completed	false	Starts the job, like Idle	Running, then a terminal state	New entry
Failed	false	Starts the job, like Idle	Running, then a terminal state	New entry
Hung	false	Starts the job, like Idle	Running, then a terminal state	New entry
Restarted (ledger had running)	false	Starts the job, like Idle	Running, then a terminal state	Old running already rewritten as hung on load
Idle, ledger write fails	false	Returns an error; nothing ran	Idle	Nothing written
Matrix 2: Run with a job ID already used
The instrument doesn't check job IDs, so the answer is the same as Matrix 1 for every state where it's idle.

State	Busy	Result of Run	Physical execution?	Ledger
Idle, after completed for this JobID	false	Runs again; returns a new outcome	Yes	New entry with a higher attempt count
Idle, after failed for this JobID	false	Runs again, with a new fault roll	Yes	New entry
Idle, after hung for this JobID	false	Runs again	Yes	New entry
Running or Hung-busy for this JobID	true	ErrBusy	No	Nothing
This is the duplicate-work defect: the driver has to check Status() before calling Run.

Matrix 3: Status() by state
State	busy	current_job_id	Latest entry in executions	Use it to decide
Idle	false	""	Terminal (completed, failed, or hung), or none	Whether a job already reached an end
Running	true	This job's ID	running, no end time	The job is in progress; don't start it again
Hung-busy	true	This job's ID	running, no end time	Same as Running, but it may never finish
Completed	false	""	completed with data_sha256 if data	Report the stored outcome
Failed	false	""	failed with the error and retryable setting	Report the stored outcome
Hung	false	""	hung with "instrument hung"	Report unknown or failed, depending on policy
Restarted	false	""	hung with "instrument restarted during the job"	The job's outcome is unknown; the physical work may have finished
Matrix 4: Run when the caller's context ends
State when the context ends	Run returns	Instrument afterwards
Idle, before the call starts	Context error, if the context was already done	Unchanged; nothing ran
Running	ctx.Err()	Keeps running to its end, then Idle; the ledger gets its terminal entry
Hung-busy	ctx.Err()	Stays busy until HANG_DURATION, then Idle; ledger gets hung
A ctx.Err() result therefore means "unknown outcome", not "failed".

Matrix 5: Run result types by outcome
Outcome from the state machine	Outcome.Error	Outcome.Retryable	Outcome.Data	Error return
Completed	""	unused	Plate reader only; nil otherwise	nil
Failed	set	FAILURES_RETRYABLE	nil	nil
Hung	never returned	never returned	never returned	Only when the context ends
Busy	never returned	never returned	never returned	ErrBusy
Ledger error	never returned	never returned	never returned	Ledger error
Context ended	never returned	never returned	never returned	ctx.Err()
Rows where the state can't produce a result are marked "never returned"; the driver must not rely on them.

What the driver should do with each row
Use Status() before Run. If the job ID is completed or failed in executions, report that and don't call Run.
Treat ErrBusy as "not started". Don't ack the command, and retry after a delay.
Treat ctx.Err() as "unknown". Don't report failed; leave the command unacked until the status is known.
Give Run a deadline. A hung instrument never returns, so the only way out is the context.
Map Outcome.Retryable straight through. It's the instrument's own view, not the driver's.

>given each driver state give a matrix for interface
The driver has two kinds of state: the process states from startup to shutdown, and the states of each command as it moves through Serve. I'll give a matrix for each. The skeleton's Serve is still a TODO, so the intended columns are marked. Nothing in these tables happens in the current code yet.

Matrix 1: process states against the interfaces
Process state	Instrument (Run, Status)	NATS	Object storage	Process effect
Config	Not built yet	Not connected	Not connected	Exit 1 on a missing or bad variable
Instrument ready	New loads the ledger; Status works; :7000 serves	Not connected	Not connected	Exit 1 if the ledger can't be read
Connected	Ready	Connected; reconnects on its own	Ready	Exit 1 if the first connection fails
Serving, idle	Ready	Waiting for commands on lab.command.<device>	Ready	Runs until the context ends; Serve returning early exits 1
Serving, job in flight	Busy: Run is blocked	Command fetched, not acked	Idle until a result needs storing	Same as above
Stopping	Keeps working on in-flight physical work	No new fetches; in-flight command stays unacked	Any pending Put is cut off by the context	Exit 0 after the log line
Matrix 2: command states against the interfaces
Command state	NATS: fetch and ack	Instrument: Status and Run	Object storage: Put	NATS: result publish	Record outcome
Fetched, not valid JSON or missing a field	Ack and drop	Not called	Not called	Not published	None; the executor's step stays running until a result arrives
Fetched, another device's command	Ack and ignore	Not called	Not called	Not published	None
Fetched, ours, Status shows the job already completed	Ack after publishing the stored outcome	Status only; Run not called	Not called	Publish the stored outcome	completed
Fetched, ours, Status shows the job already failed or hung	Ack after publishing	Status only	Not called	Publish the stored outcome	failed or unknown, per policy
Fetched, ours, not in the ledger	Not acked until done	Run, with a deadline	Only if the job produced data	Only after the outcome is known	Per outcome below
Run returns ErrBusy	Not acked; retry after a delay	Busy; nothing ran	Not called	Not published	None yet
Run returns ctx.Err()	Not acked; redelivered after AckWait	Instrument still working	Not called	Not published	Unknown; do not report failure
Run completes, no data	Ack after publishing	Completed	Not called	Publish completed	completed
Run completes with data, Put succeeds	Ack after publishing	Completed	Stored	Publish completed with data_ref	completed with data_ref
Run completes with data, Put fails	Not acked	Completed	Failed	Not published	Unknown until the job is retried or its ledger entry is read
Run fails, Retryable set	Ack after publishing	Failed	Not called	Publish failed with retryable	pending (retry)
Run fails, not retryable	Ack after publishing	Failed	Not called	Publish failed	failed
Result publish fails	Not acked	Unchanged	Unchanged	Failed	Unknown: the physical outcome exists but the record doesn't have it
Matrix 3: interface operations and their rules
Operation	Called when	Rule for the driver
Fetch on driver-<device>	Serving, idle	Fetch in batches with a one-second wait; return only when the context ends
Ack	After the result is published, or for a message that must never be retried	Never ack before the result is published
Status()	Before every Run	Use it to find out whether this JobID already ran
Run(ctx, Job)	Only when Status() shows the job hasn't run	Give it a deadline; ErrBusy and ctx.Err() mean different things
Put(ctx, key, data)	Only when the outcome has data	Key is runs/<run>/steps/<step>/<job>, the same every time
Publish lab.result.<device>	After the outcome is known and any data is stored	Same JSON for a replay of the same JobID
Gaps the matrix exposes
The Status() row is missing from today's code. Without it, every redelivered command runs again.
A deadline on Run is missing. A hang blocks the driver forever.
There's no rule for a failed Put or a failed publish. The driver either holds the command unacked and waits, or reports the failure. Pick one.
The retry row is set by Retryable alone. The driver needs a cap on attempts, or a retryable failure loops.

>review ai/diagrams md instrument and driver for the matrixes and update files

>given ai/diagrams and scripts/acceptance.sh happy path

show me a sequence of instrument states
On the happy path (FAIL_PCT=0, HANG_PCT=0), each instrument goes through the same short cycle per job. This is taken from ai/diagrams/instrument.md; I did not check it against the Go code.

#	State	busy	current_job_id	Latest ledger entry	What happens
0	Idle	false	""	none, or the last terminal entry	Ready for a job
1	Running	true	<job>	running, no end time	Run writes the ledger entry before any work starts. Duplicate Run calls get ErrBusy.
2	Completed	false	""	completed, plus data_sha256 on the plate reader	After STEP_DURATION (default 2s), Run returns Outcome{Error: ""}, nil. The driver then uploads data if needed and publishes.
3	Idle	false	""	the completed entry	Ready for the next job
For a plate reader, the completed entry carries data_sha256. The measurement bytes are not in /status. The driver uploads them to s3://…/runs/<run>/steps/<step>/<job>, and scripts/acceptance.sh check 7 later re-fetches that object and compares its hash.

The script reads these states from /status on ports 7101–7103. Its checks then need the ledger to show:

every step completed on its instrument
no step run twice (one execution per step_name)
overlapping start/end offsets for steps on different devices
One caveat: ai/diagrams/driver.md says Serve is still a TODO and executor.md says Start and the dispatch loop are TODOs. Today this sequence is the designed behavior, and the script would fail at the "nothing ran" check until those are implemented.

>update ai/diagrams md
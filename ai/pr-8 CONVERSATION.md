>analyse README and scripts.sh 
give me a matrix of possible scenarios

how to run chaos based on the matrix and record results for analysis
I'll check the compose service names and the Postgres credentials, so the commands are exact.

Here's how to run the matrix and record the results. The commands below use the service names and credentials from docker-compose.yml.

Setup
Start from a clean database, since db/init.sql changes need it:
docker compose down -v
docker compose up --build -d
Check the stack and make a results folder:
curl -s localhost:5002/health | jq
mkdir -p results
Run the baseline with every fault setting at 0, and keep its output:
./scripts/acceptance.sh | tee results/baseline-acceptance.txt
Evidence to collect for each scenario
After each run, save these into results/<id>/:

File	Command
acceptance output	./scripts/acceptance.sh "<workflow>" | tee acceptance.txt
run timeline	curl -s localhost:5002/runs/<run_id>/timeline | jq > timeline.json
step rows, including attempts	docker compose exec -T postgres psql -U lab_admin -d executor_db -c "select run_id, name, status, attempts, retry_at, error from steps where run_id='<run_id>'" > steps.txt
outbox rows	docker compose exec -T postgres psql -U lab_admin -d executor_db -c "select id, step_name, attempt, published_at from outbox where run_id='<run_id>'" > outbox.txt
instrument ledgers	for p in 7101 7102 7103; do curl -s localhost:$p/status | jq; done > instruments.json
executor log	docker compose logs --no-color executor > executor.log
driver logs	docker compose logs --no-color liquid-handler-1 incubator-1 plate-reader-1 > drivers.log
the fault command and its output	... 2>&1 | tee fault.txt
Attempts are not in the GraphQL schema or the HTTP response, so the database query is the only source for them.

Running each family
Instrument faults (D4 to D7, D9). Set the fault on the driver, then restart it:

INC_FAIL_PCT=100 CHAOS_SEED=7 docker compose up -d incubator-1   # every incubator job fails, retryable
./scripts/acceptance.sh
INC_FAIL_PCT=0 docker compose up -d incubator-1                  # restore
Use INC_HANG_PCT with HANG_DURATION=10s for hangs. A short duration keeps the runs quick. Set the values back to 0 before the next scenario. With 100 percent, every attempt fails, so the run should end failed at attempt 3. That's D9's shape. For D4 and D6, use a lower percentage and a seed where the first attempt fails and the second succeeds.

Liquid handler (D5, D7). The same, with LH_FAIL_PCT or LH_HANG_PCT. Expect the run to fail after one attempt, since the handler is not retryable.

Disconnects (E6, D1, D2). Start the run, then:

./scripts/chaos.sh disconnect executor 20 | tee fault.txt
./scripts/chaos.sh disconnect incubator-1 30 | tee fault.txt
Check the timeline afterwards.

Storage (S1, S2).

./scripts/chaos.sh storage-down 20 | tee fault.txt
Run it while a plate reader step is in progress, so the Put happens during the outage.

Random schedule. For a reproducible mix of faults:

./scripts/chaos.sh random --seed 7 --for 120 | tee fault.txt
Run the same seed twice to confirm the schedule repeats.

Executor kill (E1 to E5). chaos.sh kill executor stops the process at an arbitrary moment. For the windows that matter, time the kill from the database instead:

E2, after the start commits but before the relay sends: poll select count(*) from outbox where published_at is null until it's at least 1, then run ./scripts/chaos.sh kill executor.
E5, during a retry wait: poll select name, retry_at from steps where status='pending' and retry_at is not null, then kill.
Not reachable with the given scripts (record them as skipped):

S3, object missing: needs a manual delete from the storage bucket, which the scripts don't do.
D8, hang longer than 5 minutes: needs HANG_DURATION=6m, which makes a run take that long.
C5, two relays: needs a second executor container, set up by hand.
NATS and Postgres faults: the scripts have none.
Recording the results
Keep one row per scenario in results/RESULTS.md:

ID	Setup command	Expected (matrix)	Observed	Match	Evidence
D4	INC_FAIL_PCT=50 CHAOS_SEED=7 ...	attempt 2 after 30 s wait	steps.txt shows attempts=2	yes	results/D4/
"Match" compares the observed record with the expected column, not with whether acceptance passed. Acceptance is expected to fail on retry rows, so a retry row that fails check 5 can still match.

For each row, note the timestamps of the fault and of the first attempt's result. The wait and the hang durations are the things most likely to differ from the expected values, and the timestamps show where.

Should I write a script, scripts/chaos_run.sh, that runs one matrix row and saves these files into results/<id>/?

keep iterating:
only test with wrapper on scripts/chaos for now

Understood: all chaos runs go through a wrapper around scripts/chaos.sh, with no direct docker commands for the faults. I'll write that wrapper now, so each matrix row is one command that triggers the fault, waits for the run, and saves the evidence.

Two limits, which I'll state up front. Instrument faults (D4–D7, D9) are not in chaos.sh: its own header says to restart the driver with *_FAIL_PCT or *_HANG_PCT set, so they stay out of scope for this wrapper. And I can't run Docker here, so I'll check the script's syntax, but its behavior is unverified until it runs on the stack.

The instrument snapshot is written as several JSON documents in a row, but the summary treats it as one array. I'll collect it with jq -s so it's a single array, then check the syntax.

The script passes the syntax check, and its usage and unknown-row paths behave. I'll remove the empty results directory the test created, then commit the wrapper.

I wrote scripts/chaos_run.sh and committed it as 6b0e2e5. Each matrix row is one command, and every fault goes through scripts/chaos.sh. The wrapper starts the run, waits for the moment the fault needs, runs the fault, waits for the run to finish, and saves the evidence into results/<row>-<timestamp>/.

Rows it covers

Row	Command	Fault through chaos.sh
E1	chaos_run.sh E1	kill executor before any start
E4	chaos_run.sh E4	kill executor while a step runs
E6	chaos_run.sh E6 [secs]	disconnect executor mid-run
D1	chaos_run.sh D1 [device] [secs]	disconnect <driver> before the run starts
D2	chaos_run.sh D2 [device] [secs]	disconnect <driver> while its step runs
S1	chaos_run.sh S1 [secs]	storage-down while the plate reader reads
R	chaos_run.sh R [seed] [secs]	random alongside the run
Evidence saved per run: the run JSON, the timeline, the step rows with attempts and retry_at, the outbox rows, the instrument snapshots, executor and driver logs since the run began, the fault's output, and a summary.

Limits

Not covered: instrument faults (D4–D7, D9), E2/E3/E5, D8, C5, and S3. The wrapper doesn't drive them yet.
Not verified: I can't run Docker here, so the script has only been checked for syntax, and its usage and unknown-row paths. Its behavior on the stack is unverified until it runs.
Known issue: kill executor in chaos.sh restarts the executor immediately, so E1 may not catch the executor down for long. I'd check that on the first run.
The results/ folder is untracked, so the evidence isn't committed. Should I add it to .gitignore, or keep it in git for the analysis?

An unknown row now fails before anything is created or torn down. I'll commit the change.

Each row now starts from a full teardown and waits for the stack to be ready. The change is committed as f99a668.

What happens before every row

docker compose down -v --remove-orphans removes the containers and volumes. That clears the database, the instrument ledgers, and the NATS streams.
docker compose up -d --build starts the stack again, with the current code.
The wrapper waits, up to 180 seconds, until all of these are true:
the executor's health check responds, and its log shows "executor ready"
each driver's log shows "ready", which means its instrument is set up
each instrument's status responds and reports busy: false
Only then does the row start. If the stack isn't ready in time, the row is skipped and marked as not run, so a degraded stack can't produce a result.

Checked here: the syntax, the usage message, and the unknown-row path. An unknown row is rejected before anything is torn down or created.

Not checked: the reset and readiness on Docker, which I can't run here. The readiness signals are the log lines and the status fields that the code emits, so a change to those lines would break the wait.

Notes

A single-row run also resets, so the rows are comparable whether run alone or through all.
A full all call now includes thirteen teardowns and rebuilds. The rebuild is cached, but the total time will still be long.
number of seconds to run chaos after readiness is between 1-10s

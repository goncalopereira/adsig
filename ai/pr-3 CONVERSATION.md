>show minimum start and startrun
>show minimum test executor workflow with single command
use mocks available, including adapter
>create db mock and happy path
>show executor outcome test similar to adapter suite
>why is basic acceptance still failing
❯ ./scripts/acceptance.sh "Triple Assay"
run: run-1613edfbf86b
>Move the driver mocks the executor uses into a shared test package. This is the one real boundary breach.
Move the driver's JetStream setup from adapter.go to nats.go.
Move required to common, and dataKey to messages.
>move multiple tests to suite shape
>use list of tests like in outcomes files for ease of use
>Stream-manager seam so Start and connectStreams can be unit-tested. 
>Test executor/nats.go with the bus fakes, including ack-only-on-nil. 
>results and scheduler are the same - scheduler owns step orchestration and returns decision to service
>move results to service and move dispatch to scheduler
>show me roadmap to add outbox to decouple nats/dual write
>reconfirm models is given and no need to recreate similar types
>show roadmap to fix entity duplication and outbox
Phase 0: remove duplicate entities
Repo returns the given types. FindRun returns RunView without steps. ListSteps returns []StepView. InsertRun takes []StepTemplate.
Delete runRecord, stepRecord, runView(), stepInsert, and the conversion in CreateRun.
GetRun in the service fills rv.Steps from ListSteps.
Update fakeRepo and the sqlmock test to match. The SQL and scan order don't change.
Exit: go test ./services/... -race passes, and no type mirrors RunView or StepView.
Phase 1: move I/O out of the scheduler
scheduler.go keeps StepState, NextSteps, StartedStep, Decision (with Starts []StartedStep), and Decide(runID, steps) (Decision, error). It has no I/O imports; encoding/json and messages are allowed.
advance (in service.go) does: GetRun, then Decide, then repo.ApplyDecision. For now ApplyDecision can be a shim that calls the current dispatch path, so this phase changes no behaviour.
Remove Plan, planAdvance, and the old Decision.Start []string.
Exit: scheduler.go has no context, sql, nats or log imports. The scheduler_test.go assertions move to Starts.
Phase 2: outbox schema
Add the outbox table to db/init.sql, with a partial index on unpublished rows.
Exit: the table exists in the compose stack.
Phase 3: one transaction for step update and command
ApplyDecision(ctx, runID, d Decision): in one transaction, mark each start running where still pending, insert an outbox row only for rows that changed, and set the run status if d.RunStatus is set.
Remove SetStepStatus for running and the revert branch.
sqlmock test: BEGIN, UPDATE, INSERT, COMMIT. A non-pending step produces no insert.
Exit: the dispatch tests assert on outbox inserts, not on publish calls.
Phase 4: relay
relay.go: a goroutine started in Start, stopped in Close. It waits for a wake signal or a 1-second ticker, then claims up to 100 rows with FOR UPDATE SKIP LOCKED, ordered by id, and publishes them.
A row is marked published only after its publish succeeds. On the first failure, the batch stops and retries later, so order is kept.
The wake signal is a size-1 buffered channel, sent non-blockingly after each commit.
Exit: relay tests cover publish order, stop-on-error, and mark-after-publish. A failed mark causes a duplicate on the next pass, which is allowed.
Phase 5: retention and verification
Delete published rows older than 7 days.
Run acceptance.sh.
Kill the executor mid-run, restart it, and confirm the run finishes with no step executed twice (check 5 of the acceptance script).
Dependencies
Phase 0 is independent and goes first.
Phase 1 depends on Phase 0, since Decide uses StepState and the RunView conversion.
Phases 2 and 3 depend on Phase 1.
Phase 4 depends on Phase 3.
Phase 5 depends on everything.

>proposal, mapper between entities, only service can map contract to different layer
>proposal, extract mapper for service
>review archiectural boundaries and cotnracts from repo against golangci
>review amount of code and file sprawl for exercise and boundaries
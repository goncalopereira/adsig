show roadmap for hung steps and retryable
Before writing the roadmap, I'll check how the code handles a hang and the Retryable flag today, so the roadmap starts from the real behavior.

The code confirms the current behavior. I'll check one more thing before writing the roadmap: whether the acceptance script's "no step ran more than once" rule would fail if retries re-ran a step.

Roadmap: hung steps and Retryable
What the code does today
Hang: the instrument sleeps for HANG_DURATION (default 30s), then records hung and returns that outcome. The driver turns it into StatusHung, and the executor marks the step failed. The executor never times out a step itself, so a driver that dies mid-hang leaves the step running forever.
Retryable: the driver sets it from the instrument's flag. The executor never reads it, so every failure ends the run.
Duplicate safety: the driver replays by JobID from the instrument ledger. A repeated command returns the earlier outcome without running the device again. That replay is the reason JobID is stable, and it is also what blocks a naive retry: the same JobID would return the old failure.
Decisions to make first
Is a hang a failure, or a pending retry? The instrument reports hung after the device is free again, so the record can say failed with the driver's retryable flag.
Does the executor time out a step? A timeout records failed while the device may still be busy. The record would then describe the step as over before the instrument is free. The instrument has no cancel, so the device stays busy until the hang ends.
Per-attempt JobID? A retry needs a new JobID, otherwise the replay returns the old failure. That means JobID is no longer one per step, and the attempt number has to be stored.
Acceptance check 5 conflict. acceptance.sh counts every execution per step, not only completed ones, so a retry would fail check 5. The README says to reset the fault settings to 0 before acceptance, so the happy path is unaffected, but the note has to say so.
Phases
Phase	Work	Depends on
H1. Semantics	Write the rules: a hang is reported by the instrument after HANG_DURATION; the executor fails the step on hung or failed; the record never says completed for a hung step. Record the answers to decisions 1–4 in NOTES.md.	None
H2. Timeout policy	Pick one: (a) no executor timeout, the instrument's own hung report is the only signal; or (b) a per-step timeout that marks the step failed and keeps the device occupied until the driver reports. Recommended: (a), because a timeout can disagree with the instrument.	H1
H3. Driver-side hang signal	Check that the driver reports hung even when the instrument is busy after the hang. Test with HANG_PCT=100 and a short HANG_DURATION.	H1
R1. Retry rule	Retry only when Retryable is true, using the instrument's own flag: the liquid handler is false, the incubator and plate reader are true. Never retry a hung step that is not retryable.	H1
R2. Attempts in the record	Add attempts to steps in db/init.sql, and increment it on each start.	R1
R3. Attempt-scoped JobID	JobID becomes runID-stepName-attempt. The mapper builds it from the attempt, so the replay still deduplicates within one attempt.	R2
R4. Retry transition	A failed retryable step returns to pending with attempts below the limit, so the scheduler starts it again. Dependents stay pending until the step completes. At the limit, the step is failed and the run fails.	R2, R3
R5. Retry limit	Set a limit, for example 3, in workflows.yaml or as a constant. Document it in NOTES.md.	R4
R6. Cancel during retry	A cancelled run never restarts a retry. CancelRun already cancels pending steps, so a retrying step is cancelled too. Test it.	R4
T1. Unit tests	Scheduler: retryable failure returns to pending; non-retryable fails the run; limit reached fails. Mapper: attempt-scoped JobID.	R4
T2. Repo tests	sqlmock: the attempt counter increments in the same transaction as the start.	R2
T3. Driver tests	Fake instrument returns Retryable=true and false; the driver reports each correctly.	H3
T4. Chaos	INC_FAIL_PCT with a fixed CHAOS_SEED: the incubator step retries, the record shows attempts above 1, and the run completes or fails as the seed dictates.	R5, T1–T3
N1. Note	Record the decisions and the acceptance conflict.	H1, R5
Dependencies and order
H1 first, since every other phase depends on it. Then R1 to R3, which changes identifiers and the schema, so do it before the retry logic. T1 to T3 come with each phase. T4 needs the Docker stack, so it is the last step and is unverified until then.

Open risks
The attempt-scoped JobID means a driver that has already run attempt 1 will run attempt 2 on the device. That is the intended behavior, but it changes what "duplicate" means in the note.
A retried incubator step can run after a hung step has freed the device, so the scheduler's one-step-per-device rule must still hold during the retry.
Decision needed
Should I write H1, the semantics, into NOTES.md now, so the answers to decisions 1–4 are recorded before any code changes?

Yes, you need to decide four things, plus one value. I've written my recommended answers into NOTES.md as proposals, under "Hung steps and retries: semantics".

Is a hang a failure? I recommend yes. A hung step fails, and the run fails unless the step is retryable. The record never says completed for a hung step.
Should the executor time out a step? I recommend no. The instrument's own hung report is the only signal. A timeout would mark a step failed while its device is still busy.
Should each attempt get its own JobID? I recommend yes, as runID-stepName-attempt. Without it, a retry returns the old failure from the driver's replay.
Is the acceptance conflict acceptable? I recommend yes. Check 5 counts every execution, so a retry would fail it. The check only runs on the happy path, where nothing retries, and the README already says to reset the fault settings first.
What is the retry limit? I suggest 3 attempts per step. Non-retryable failures never retry, whatever the limit.
Reply with yes or a different answer for each, and I'll move the agreed answers out of "proposed" and start phase H2.

1. hang is a failure and run fails unless retryable
2. only trust the instrument - instrument can lock run - question, how could it recover somehow?
3. is job schema fixed or can we add a retry field explicit and max retry
4. explain 
5. go with 3 magical number
I'll answer each point, then record the agreed ones in NOTES.md.

1. Hang is a failure. Agreed. A hung step fails, and the run fails unless the step is retryable.

2. Trusting only the instrument: how does it recover? The executor can't recover a hang by itself. It has no way to see the device, and it can't cancel the instrument. The instrument's own signal is the only trustworthy one. Here is how a hang resolves in each case:

The device finishes its hang. The instrument frees itself after HANG_DURATION and reports hung. The driver reports it, and the step fails. This is the normal path, and it's already in the code.
The driver dies during the hang. The driver reads the instrument's ledger when it restarts (loadLedger). It can report the outcome then, because the ledger records what happened. The executor only sees the result once it arrives.
The instrument never reports. The step stays running. The record is honest about that, but the run waits indefinitely. Nothing in the README asks us to recover from this.
So the recovery is on the driver side: it reads the ledger on restart and reports what the instrument did. The executor needs no timeout. If you want the operator to be able to end a stuck step by hand, that would need a new action, such as a GraphQL mutation. It's not in the README's scope, so I'd leave it out and record it as a limit.

3. Can the job schema take a retry field? Yes, partly. messages.JobCommand is our own type, so it can take an attempt field. instrument.Job is fixed, so it can't, and it doesn't need to: the attempt only has to appear in the JobID. The maximum retry count doesn't belong on the command. It is executor policy, so it lives with the workflow config or a constant. The driver never needs to know it. So: add attempt to JobCommand, keep the maximum in the executor.

4. The acceptance conflict, in plain terms. Check 5 of acceptance.sh asks whether any step ran twice on its instrument. It counts every attempt, including failed ones. A retry is a second attempt, so it would fail the check. The check is meant for a clean run, where nothing fails and nothing retries. So the conflict only matters if someone runs acceptance with faults turned on. The README already says to set the fault settings to 0 first. I'll record that as accepted.

5. Retry limit of 3. Agreed.

Now the notes.

Decisions 1, 3, 4, and 5 are agreed and recorded in NOTES.md. Decision 2 is still a proposal, because it needs your answer.

Decision 2 is whether recovery from a hang is the driver reading the instrument's ledger on restart, with no executor timeout, and a step that never reports staying running. Do you agree, or should the operator be able to end a stuck step?

continue iterating on 2:
a instrument restart resets state so driver can set to failure?
instrument doesnt report hung , how does instrument know? is it internal? adapter does not know?
I'll check the code before answering. Two things to confirm: how the instrument decides a job will hang, and what a restart does to a job that was running.

This changes what I told you earlier, so I'll correct the record before answering.

The instrument knows internally. It picks the fault when a job starts, from CHAOS_SEED, and it times the hang itself. Its ledger records hung after HANG_DURATION.
The adapter does not learn of a hang through Run. The code says so: done is never written for a hung job. Run returns only when the context ends. My earlier note said the driver reports hung after the hang, which was wrong.
A restart does not reset the ledger. The ledger persists. On restart, loadLedger marks any job still recorded as running as hung, with the error "instrument restarted during the job". The in-memory busy flag does reset.
So the driver can learn about a hang from Status(), which is already in the Instrument interface. Here is the recovery I'd propose: the driver polls Status() for the job's execution until it reaches a terminal outcome, then reports that outcome and acks. This works for a hang, a failure, and a restart, and uses only the instrument interface.

I'll correct the notes now.

Here's what the code does, which corrects my earlier answer.

a. Does a restart reset the state? Not the record. The ledger is on disk and survives. On restart, loadLedger finds any execution still marked running and writes it as hung, with the error "instrument restarted during the job". Only the in-memory busy flag resets, so the driver doesn't need to set anything to failure. It reports what the ledger says.

b. How does the instrument know about a hang, and does the adapter know?

The instrument knows internally. When a job starts, it picks the fault from CHAOS_SEED, and if the fault is a hang it sleeps for HANG_DURATION and then writes hung to its ledger.
The adapter does not learn of it from Run. For a hang, the code never writes to the done channel, so Run returns only when the caller's context ends. My earlier note said the driver reports hung after the hang, and that was wrong.
The adapter can learn of it from Status(). That method is already in the Instrument interface, and it returns the ledger, including the outcome of each execution.
So the proposal for decision 2 is that the driver polls Status() for the job until its execution is no longer running, then reports that outcome and acks. This handles a hang, a failure, and a restart with one mechanism, and it uses only the interface we already have.

I've corrected the "Hung steps and retries" section in NOTES.md to match. Decision 2 is still marked as a proposal. Do you agree with polling Status() as the way the driver learns of a hang?

Decision 2 is agreed and recorded in NOTES.md. All five decisions for hung steps and retries are now settled.

The driver polls its own instrument's Status() for the job until the execution is no longer running. It then reports that outcome and acks. The executor never times out a step.

This changes the roadmap as follows:

H2 (timeout policy) is decided: no executor timeout.
H3 (driver-side hang signal) becomes the status poll in the driver, and its test needs HANG_PCT=100 with a short HANG_DURATION.
R2 and R3 still need the attempts column and the attempt field on JobCommand. Both are our types, so they can change.
Should I start with H3, the driver poll, and its tests?

explain h3
H3: the driver learns of a hang by polling its instrument
The problem it solves
Today the driver calls Run and waits for the result. For a hang, Run never returns, so the command handler blocks until the process stops. The driver never acks the command, and it never reports a result, even though the instrument has already written hung to its ledger.

What changes
The driver waits on two things at once:

Run returns. This is the normal path for a completed or failed job. It works as it does now.
The ledger says the job is over. The driver polls Status() every 250 ms and looks up the execution for its JobID. When the execution's outcome is no longer running, the driver takes that outcome as the result.
Whichever happens first wins. The driver reports that outcome, acks the command, and cancels the context it passed to Run. Cancelling only stops the driver's wait; the instrument's work carries on in the instrument, as before.

Why this covers the cases
Hang: the instrument writes hung after HANG_DURATION. The next poll sees it, and the driver reports hung.
Failure or completion: Run returns first, and the poll is never needed. It is harmless if it runs anyway.
Driver restart during a job: the ledger survives, and loadLedger has already written the job as hung. The redelivered command finds that execution, so the driver reports it without running the device again. This is the replay path that already exists.
Where it goes in the code
services/driver/adapter.go: the function that runs a fresh job currently calls Run synchronously. It becomes a goroutine that calls Run, plus a poll loop. The loop reads Status() and matches on JobID.
No change to instrument.go, which is fixed. Only the interface methods Run and Status, which are already in the Instrument interface, are used.
Open details
Busy device during the hang. While the instrument is hung, a new command for the same device gets ErrBusy. The driver already handles that: it returns an error, and the command is redelivered. It may be redelivered many times during a long hang, which is acceptable.
Poll interval. 250 ms is a guess. It only sets how quickly a hang is reported, so it can be tuned later.
No timeout. The poll has no deadline. If the instrument never writes a terminal outcome, the driver waits, and so does the run. That matches decision 2.
Tests
Hang reported: a fake instrument whose ledger goes running then hung, with Run blocking forever. The driver reports hung and acks.
Normal completion unchanged: Run returns completed first. The driver reports it, and the poll is never needed.
Restart: the ledger already has a hung execution for the job. Redelivery reports hung without calling Run.
Chaos (not unit): HANG_PCT=100 with a short HANG_DURATION against the stack. The run's step fails after the hang, and the record shows failed.
Should I start H3 with the unit tests, which define the behavior before the change?

terating, on retryable instruments is hung a failure that can rerun?
I'll check which branch sets Retryable on a hung result, so the answer matches the code.

Under the rules we agreed, yes, but only on the instruments that report it as retryable. The code also shows a gap in how hung results are reported today.

What the rules say

A hung step fails.
It reruns only if the instrument says the step is retryable.
The liquid handler is Retryable=false, so a hung dispense is not rerun, because a part-dispensed plate can't be dispensed again safely.
The incubator and the plate reader are Retryable=true, so a hung step on either is rerun as a new attempt.
The gap: publishOutcome in adapter.go sets Retryable only on the failed branch. The hung branch never sets it, so a hung result always reports Retryable=false, even on an incubator. Under our rules, that would stop the incubator from ever rerunning after a hang.

The fix is one line: the hung branch should set res.Retryable = in.FailuresRetryable(), the same as the failed branch. The instrument's own flag decides, as the README intends.

I'd make that fix as part of H3, since H3 touches this same function, and add a test: a hung incubator reports Retryable=true, and a hung liquid handler reports false. Should I include it?
when instrument restarts after hung does it move to idle?
Yes. The device is idle, but its last execution stays recorded as hung. I checked the code to confirm both halves.

What a restart does

The process starts, and the in-memory state is empty, including the busy flag. Status() reports Busy: false and no current job, so the instrument looks idle.
loadLedger reads the ledger from disk. Any execution still recorded as running is rewritten as hung, with the error "instrument restarted during the job", and appended to the ledger.
Each execution from before the restart stays in Status().Executions, so the hang is still visible.
Two cases

Restart during a hang: the job was running in the ledger, so it becomes hung. The device is idle, because the goroutine that was sleeping died with the process.
Restart after the hang ended: the ledger already says hung, so nothing changes. The device is idle.
What the driver sees. A redelivered command for that JobID finds the hung execution in the ledger, and replay reports hung without running the device again. That is the behavior H3 relies on.

Consequence for retries. A retry must not reuse the old JobID, because the replay would return the same hung result again. That is why R3 makes JobID attempt-scoped.
hung only moves if instrument restarted?
No. A hang moves to hung on its own, after HANG_DURATION, with no restart. There are two ways it gets there:

The normal path. When a job starts, the instrument picks its fault from CHAOS_SEED. If the fault is a hang, work() sleeps for HANG_DURATION, then calls finish(exec, OutcomeHung, ...). That writes hung to the ledger, and the device is free again.
A restart. loadLedger changes any execution still running to hung. This only covers the case where the process died before the normal path finished.
So during a hang, the ledger says running until HANG_DURATION has passed. Then it says hung, with the device already free. The driver's status poll in H3 relies on this: it sees hung at the end of the hang, not only after a restart.
driver poll would update to hung the moment status changes to hung?
Yes, within one poll interval. The driver sees hung at most 250 ms after the instrument writes it, and usually sooner or later depending on when the poll lands.

The reason it's prompt is that Status() reads the same in-memory execution records that finish() updates, under the same lock. Once finish() has run, the next Status() call returns hung. The poll does not read the ledger file; it reads the in-memory copy.

Two details to keep in mind:

Latency is bounded by the poll interval. If the poll is 250 ms, a hang is reported between 0 and 250 ms after it ends. That only delays the report; it doesn't change the outcome.
The poll doesn't need to wait for Run. For a hang, Run never returns, so the poll is the only thing that can report it. For a completed or failed job, Run returns first, and the poll is redundant.
show roadmap
Roadmap: hung steps and retries
Step	Work	Status
H1. Semantics	Hang is a failure; run fails unless retryable; no executor timeout; attempt-scoped JobID; acceptance check 5 accepted; retry limit 3	Done. Recorded in NOTES.md.
H2. Timeout policy	No executor timeout. The instrument's own outcome is the signal.	Done (decision 2)
H3. Driver status poll	Driver polls Status() for its job every 250 ms; reports the first terminal outcome, from Run or from the poll; acks; cancels its wait	Open. Design settled.
H3a. Hung retryability (gap)	publishOutcome sets Retryable only for failed. A hung result always reports Retryable=false, so an incubator could never rerun after a hang. Set it on the hung branch too, from FailuresRetryable().	Open. Found during this review.
R1. Retry rule	Retry only when the result's Retryable is true: liquid handler false, incubator and plate reader true	Open. Needs H3a first.
R2. Attempts in the record	attempts column on steps in db/init.sql, incremented in the same transaction as each start	Open
R3. Attempt-scoped identity	attempt field on messages.JobCommand; JobID becomes runID-stepName-attempt. The instrument's Job is fixed and unchanged.	Open
R4. Retry transition	Retryable failure within the limit returns the step to pending; dependents stay pending; at the limit the step is failed and the run fails	Open. Needs R2 and R3.
R5. Retry limit	3 attempts per step, as a constant or in workflows.yaml	Open. Value agreed.
R6. Cancel during retry	A cancelled run never restarts a retry	Open
T1. Scheduler and mapper tests	Retryable returns to pending; non-retryable fails the run; limit reached fails; attempt-scoped JobID	Open
T2. Repo tests	Attempt counter increments in the same transaction as the start	Open
T3. Driver tests	Poll reports hung (the status changed without Run returning); normal completion unchanged; restart reports hung from the ledger; hung Retryable per instrument	Open
T4. Chaos on the stack	HANG_PCT=100 with a short HANG_DURATION; INC_FAIL_PCT with a fixed CHAOS_SEED to show a retry	Open. Needs Docker.
N1. Note	Record H3 and R1–R6 results and the acceptance conflict	Partly done. Semantics recorded; results still to add.
Order: H3a is a one-line fix, so it goes into H3. H3 comes first, then R1 to R3, then R4 to R6. The tests run with each phase. T4 needs the Docker stack, so it is the last step and stays unverified until it runs.

Open risk: a retried step uses a new JobID, so the driver runs it again on the device. That is intended, but the note has to say so, since it changes what "duplicate" means.

decision gaps
Here are the decisions still open for hung steps and retries. I've grouped them by whether the code can't be written without them.

Must decide before coding
Status while a retry is waiting. The status values are fixed: pending, running, completed, failed, cancelled. There is no retrying. Recommended: the step goes back to pending, and the run stays running.
Is a failed attempt "failed" in the record? Recommended: no. The step is pending between attempts, failed only when attempts are exhausted or the failure is not retryable. The ledger keeps the history of each attempt.
Stale results. A hung attempt can report after a newer attempt has started. The result has to carry its attempt number, so the executor can ignore results from attempts that are no longer current. Recommended: yes, and this needs an attempt field on JobResult as well as JobCommand.
Redelivery limit. A retry command for a busy device gets ErrBusy and is redelivered. If the JetStream consumer has a maximum delivery count, the command can be dropped during a long hang, and the step stays pending forever. Recommended: check the consumer config, then either set the limit high enough or have the executor re-send the pending step. This is a real gap, so check it before H3.
Where the limit lives. workflows.yaml is given, so it can't gain a max_attempts key. Recommended: a constant of 3 in the executor.
Can decide during implementation
Retry timing. Retry immediately after a terminal outcome, or after a delay? Recommended: immediately. A busy device already causes redelivery, which spaces the attempts out.
Attempt visibility. RunView and StepView are fixed, so attempts cannot appear in HTTP. Recommended: expose it in GraphQL only, as Step.attempts.
Error and data on retry. Does step.error clear when a retry starts? Does data_ref come only from the attempt that completed? Recommended: clear the error when a retry starts, and keep data_ref only from the completed attempt.
Retry on another device. Recommended: no. A step always runs on its own device.
Independent steps after a permanent failure. The current rule keeps independent steps running and fails the run once nothing is running. Recommended: keep it.
Decisions that are already made
A hang is a failure, and the run fails unless the step is retryable.
The executor has no timeout. The driver polls Status().
Retryability comes from the instrument's flag, including for hung results.
The limit is 3 attempts.
Decisions 1, 3, and 4 block the code. I'd settle 4 first, since it depends on a JetStream setting I haven't checked yet. Should I check the consumer configuration?
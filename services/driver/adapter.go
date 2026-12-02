package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
)

const busyRetryDelay = 10 * time.Second

var errDataLost = errors.New("completed job's data is missing or does not match the ledger")

// Serve is the driver side of the work. This file is yours.
//
// It connects one instrument to the rest of the system. It is called once when
// the driver process starts, and is expected to run until ctx ends. Keep the
// name and the signature.
//
// The instrument is in instrument/instrument.go. Read it, but do not change it.
func Serve(ctx context.Context, inst *instrument.Instrument, nc *nats.Conn, st *storage.Storage) error {
	cons, pub, err := connectCommands(ctx, nc, inst.DeviceID())
	if err != nil {
		return err
	}
	return serveWith(ctx, cons, inst, pub, st)
}

// Instrument is the part of the instrument the driver uses. The real
// *instrument.Instrument and mocks.Instrument both satisfy it.
type Instrument interface {
	Run(ctx context.Context, job instrument.Job) (instrument.Outcome, error)
	Status() instrument.Status
	DeviceID() string
	FailuresRetryable() bool
}

// Store keeps measurement data and returns its ref.
type Store interface {
	Put(ctx context.Context, key string, data []byte) (string, error)
	Get(ctx context.Context, key string) ([]byte, error)
	Exists(ctx context.Context, key string) (bool, error)
	Ref(key string) string
}

var (
	_ Instrument = (*instrument.Instrument)(nil)
)

func serveWith(ctx context.Context, cons consumer, in Instrument, pub bus.Publisher, store Store) error {
	stop, err := cons.Consume(func(d bus.Message) {
		cmd, err := validateCommand(d.Data())
		if err != nil {
			log.Printf("driver %s: terminating command: %v", in.DeviceID(), err)
			if termErr := d.Term(); termErr != nil {
				log.Printf("driver %s: term: %v", in.DeviceID(), termErr)
			}
			return
		}
		// The consumer filters by subject, but the payload's device is what the
		// command says to run on. A mismatch is acked so it is not redelivered
		// to this driver, and never run here.
		if cmd.Device != in.DeviceID() {
			if ackErr := d.Ack(); ackErr != nil {
				log.Printf("driver %s: ack: %v", in.DeviceID(), ackErr)
			}
			return
		}
		err = handleCommand(ctx, in, pub, store, cmd)
		if err != nil {
			log.Printf("driver %s: job %s: %v", in.DeviceID(), cmd.JobID, err)
		}
		settle(d, err)
	})
	if err != nil {
		return err
	}
	defer stop()
	<-ctx.Done()
	return ctx.Err()
}

// settle decides the delivery's fate from the outcome of handleCommand.
// Anything other than success or a busy instrument is left unacked for redelivery.
func settle(d bus.Message, err error) {
	switch {
	case err == nil:
		if ackErr := d.Ack(); ackErr != nil {
			log.Printf("driver: ack: %v", ackErr)
		}
	case errors.Is(err, instrument.ErrBusy):
		if nakErr := d.Nak(busyRetryDelay); nakErr != nil {
			log.Printf("driver: nak: %v", nakErr)
		}
	}
}

func validateCommand(data []byte) (messages.JobCommand, error) {
	var cmd messages.JobCommand
	if err := json.Unmarshal(data, &cmd); err != nil {
		return messages.JobCommand{}, fmt.Errorf("unreadable command: %w", err)
	}
	required := []struct{ name, value string }{
		{"job_id", cmd.JobID},
		{"run_id", cmd.RunID},
		{"step_name", cmd.StepName},
		{"device", cmd.Device},
	}
	for _, f := range required {
		if f.value == "" {
			return messages.JobCommand{}, fmt.Errorf("missing %s", f.name)
		}
	}
	return cmd, nil
}

// handleCommand admits one command: refuses it while the instrument is busy,
// replays it from the ledger if the job already has an execution, and runs it otherwise.
func handleCommand(ctx context.Context, in Instrument, pub bus.Publisher, store Store, cmd messages.JobCommand) error {
	st := in.Status()
	if st.Busy {
		return fmt.Errorf("%w: %s is busy with %s", instrument.ErrBusy, in.DeviceID(), st.CurrentJobID)
	}
	if prior, ok := latestExecution(st, cmd.JobID); ok {
		return replay(ctx, in, pub, store, cmd, prior)
	}
	return runFresh(ctx, in, pub, store, cmd)
}

// statusPollInterval is how often the driver checks its instrument's ledger
// while a job runs. A hang shows only there, since Run never returns for one.
const statusPollInterval = 250 * time.Millisecond

// runFresh runs the job and reports its outcome. Run and the ledger race: Run
// returns a completed job with its data, and reports a hang or a failure only
// by returning. The ledger is checked on a timer, so a hang is reported when it
// ends, even though Run never returns.
func runFresh(ctx context.Context, in Instrument, pub bus.Publisher, store Store, cmd messages.JobCommand) error {
	runCtx, stopRun := context.WithCancel(ctx)
	defer stopRun()
	type ran struct {
		out instrument.Outcome
		err error
	}
	runDone := make(chan ran, 1)
	go func() {
		out, err := in.Run(runCtx, jobOf(cmd))
		runDone <- ran{out, err}
	}()

	ticker := time.NewTicker(statusPollInterval)
	defer ticker.Stop()
	for {
		select {
		case r := <-runDone:
			if r.err != nil {
				return r.err
			}
			return reportRan(ctx, in, pub, store, cmd, r.out)
		case <-ticker.C:
			exec, ok := latestExecution(in.Status(), cmd.JobID)
			if !ok || exec.Outcome == instrument.OutcomeRunning || exec.Outcome == instrument.OutcomeCompleted {
				continue
			}
			stopRun()
			return publishOutcome(ctx, in, pub, cmd, exec, "")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// reportRan confirms the ledger recorded the outcome Run reported, stores any
// data, and publishes the result.
func reportRan(ctx context.Context, in Instrument, pub bus.Publisher, store Store, cmd messages.JobCommand, out instrument.Outcome) error {
	exec, err := ledgerEntry(in, cmd.JobID)
	if err != nil {
		return err
	}
	if want := outcomeOf(out); exec.Outcome != want {
		return fmt.Errorf("job %s: instrument says %s, outcome was %s", cmd.JobID, exec.Outcome, want)
	}
	var dataRef string
	if exec.Outcome == instrument.OutcomeCompleted && len(out.Data) > 0 {
		if dataRef, err = store.Put(ctx, storage.DataKey(cmd.RunID, cmd.StepName, cmd.JobID), out.Data); err != nil {
			return err
		}
	}
	return publishOutcome(ctx, in, pub, cmd, exec, dataRef)
}

// replay publishes what the ledger already holds for a job, without running it again.
func replay(ctx context.Context, in Instrument, pub bus.Publisher, store Store, cmd messages.JobCommand, prior instrument.Execution) error {
	if prior.Outcome != instrument.OutcomeCompleted || prior.DataSHA256 == nil {
		return publishOutcome(ctx, in, pub, cmd, prior, "")
	}
	ref, err := recoverData(ctx, store, cmd, *prior.DataSHA256)
	switch {
	case errors.Is(err, errDataLost):
		res := baseResult(in, cmd)
		res.Status = messages.StatusDataLost
		res.Error = err.Error()
		return publishResult(ctx, pub, res)
	case err != nil:
		return err
	}
	return publishOutcome(ctx, in, pub, cmd, prior, ref)
}

// recoverData finds a completed job's stored data and checks it against the ledger digest.
func recoverData(ctx context.Context, store Store, cmd messages.JobCommand, wantSHA string) (string, error) {
	key := storage.DataKey(cmd.RunID, cmd.StepName, cmd.JobID)
	ok, err := store.Exists(ctx, key)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errDataLost
	}
	data, err := store.Get(ctx, key)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != wantSHA {
		return "", errDataLost
	}
	return store.Ref(key), nil
}

func jobOf(cmd messages.JobCommand) instrument.Job {
	return instrument.Job{JobID: cmd.JobID, RunID: cmd.RunID, StepName: cmd.StepName}
}

func outcomeOf(out instrument.Outcome) string {
	if out.Error != "" {
		return instrument.OutcomeFailed
	}
	return instrument.OutcomeCompleted
}

// ledgerEntry reads the job's latest execution from the instrument's ledger now.
func ledgerEntry(in Instrument, jobID string) (instrument.Execution, error) {
	exec, ok := latestExecution(in.Status(), jobID)
	if !ok {
		return instrument.Execution{}, fmt.Errorf("job %s: no ledger entry", jobID)
	}
	return exec, nil
}

func latestExecution(st instrument.Status, jobID string) (instrument.Execution, bool) {
	for i := len(st.Executions) - 1; i >= 0; i-- {
		if st.Executions[i].JobID == jobID {
			return st.Executions[i], true
		}
	}
	return instrument.Execution{}, false
}

// publishOutcome is the only place a ledger execution becomes a published result.
func publishOutcome(ctx context.Context, in Instrument, pub bus.Publisher, cmd messages.JobCommand, exec instrument.Execution, dataRef string) error {
	res := baseResult(in, cmd)
	res.DataRef = dataRef
	switch exec.Outcome {
	case instrument.OutcomeCompleted:
		res.Status = messages.StatusCompleted
	case instrument.OutcomeFailed:
		res.Status = messages.StatusFailed
		res.Error = exec.Error
		res.Retryable = in.FailuresRetryable()
	case instrument.OutcomeHung:
		res.Status = messages.StatusHung
		res.Error = exec.Error
		res.Retryable = in.FailuresRetryable()
	default:
		return fmt.Errorf("job %s: previous execution ended %s", cmd.JobID, exec.Outcome)
	}
	return publishResult(ctx, pub, res)
}

func baseResult(in Instrument, cmd messages.JobCommand) messages.JobResult {
	return messages.JobResult{
		JobID:    cmd.JobID,
		RunID:    cmd.RunID,
		StepName: cmd.StepName,
		Device:   in.DeviceID(),
		Attempt:  cmd.Attempt,
	}
}

func publishResult(ctx context.Context, pub bus.Publisher, res messages.JobResult) error {
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return pub.Publish(ctx, messages.ResultSubject(res.Device), data)
}

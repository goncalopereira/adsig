package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
)

var errDataLost = errors.New("completed job's data is missing or does not match the ledger")

// Serve is the driver side of the work. This file is yours.
//
// It connects one instrument to the rest of the system. It is called once when
// the driver process starts, and is expected to run until ctx ends. Keep the
// name and the signature.
//
// The instrument is in instrument/instrument.go. Read it, but do not change it.
func Serve(ctx context.Context, inst *instrument.Instrument, nc *nats.Conn, st *storage.Storage) error {
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, commandStream, commandConsumerConfig(inst.DeviceID()))
	if err != nil {
		return err
	}
	return serveWith(ctx, jsConsumer{cons: cons}, inst, jsPublisher{js: js}, st)
}

// Instrument is the part of the instrument the driver uses. The real
// *instrument.Instrument and mocks.Instrument both satisfy it.
type Instrument interface {
	Run(ctx context.Context, job instrument.Job) (instrument.Outcome, error)
	Status() instrument.Status
	DeviceID() string
	FailuresRetryable() bool
}

// Publisher sends a result to a subject.
type Publisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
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

func serveWith(ctx context.Context, cons consumer, in Instrument, pub Publisher, store Store) error {
	stop, err := cons.Consume(func(d Delivery) {
		cmd, err := validateCommand(d.Data())
		if err != nil {
			log.Printf("driver %s: terminating command: %v", in.DeviceID(), err)
			d.Term()
			return
		}
		if cmd.Device != in.DeviceID() {
			d.Ack()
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
func settle(d Delivery, err error) {
	switch {
	case err == nil:
		d.Ack()
	case errors.Is(err, instrument.ErrBusy):
		d.Nak(busyRetryDelay)
	}
}

func validateCommand(data []byte) (JobCommand, error) {
	var cmd JobCommand
	if err := json.Unmarshal(data, &cmd); err != nil {
		return JobCommand{}, fmt.Errorf("unreadable command: %w", err)
	}
	required := []struct{ name, value string }{
		{"job_id", cmd.JobID},
		{"run_id", cmd.RunID},
		{"step_name", cmd.StepName},
		{"device", cmd.Device},
	}
	for _, f := range required {
		if f.value == "" {
			return JobCommand{}, fmt.Errorf("missing %s", f.name)
		}
	}
	return cmd, nil
}

// handleCommand admits one command: refuses it while the instrument is busy,
// answers it from the ledger if the job already has an execution, and runs it otherwise.
func handleCommand(ctx context.Context, in Instrument, pub Publisher, store Store, cmd JobCommand) error {
	st := in.Status()
	if st.Busy {
		return fmt.Errorf("%w: %s is busy with %s", instrument.ErrBusy, in.DeviceID(), st.CurrentJobID)
	}
	if prior, ok := latestExecution(st, cmd.JobID); ok {
		return replay(ctx, in, pub, store, cmd, prior)
	}
	return runFresh(ctx, in, pub, store, cmd)
}

// replay publishes the outcome the ledger already holds, without running the job again.
func replay(ctx context.Context, in Instrument, pub Publisher, store Store, cmd JobCommand, prior instrument.Execution) error {
	res, err := resultFor(in, cmd, prior.Outcome, prior.Error)
	if err != nil {
		return err
	}
	if prior.Outcome == instrument.OutcomeCompleted && prior.DataSHA256 != nil {
		ref, err := recoverData(ctx, store, cmd, *prior.DataSHA256)
		switch {
		case errors.Is(err, errDataLost):
			res.Status = "data_lost"
			res.Error = err.Error()
		case err != nil:
			return err
		default:
			res.DataRef = ref
		}
	}
	return publishResult(ctx, pub, res)
}

// recoverData finds a completed job's stored data and checks it against the ledger digest.
func recoverData(ctx context.Context, store Store, cmd JobCommand, wantSHA string) (string, error) {
	key := dataKey(cmd)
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

// runFresh runs the job, checks the ledger agrees with what Run reported, stores
// any data, and publishes the result.
func runFresh(ctx context.Context, in Instrument, pub Publisher, store Store, cmd JobCommand) error {
	out, err := in.Run(ctx, jobOf(cmd))
	if err != nil {
		return err
	}
	outcome := outcomeOf(out)
	if err := verifyLedger(in, cmd.JobID, outcome); err != nil {
		return err
	}
	res, err := resultFor(in, cmd, outcome, out.Error)
	if err != nil {
		return err
	}
	if outcome == instrument.OutcomeCompleted && len(out.Data) > 0 {
		if res.DataRef, err = store.Put(ctx, dataKey(cmd), out.Data); err != nil {
			return err
		}
	}
	return publishResult(ctx, pub, res)
}

func jobOf(cmd JobCommand) instrument.Job {
	return instrument.Job{JobID: cmd.JobID, RunID: cmd.RunID, StepName: cmd.StepName}
}

func outcomeOf(out instrument.Outcome) string {
	if out.Error != "" {
		return instrument.OutcomeFailed
	}
	return instrument.OutcomeCompleted
}

// verifyLedger checks the instrument's record of the job matches the outcome Run reported.
func verifyLedger(in Instrument, jobID, outcome string) error {
	recorded, ok := latestExecution(in.Status(), jobID)
	if !ok {
		return fmt.Errorf("job %s: no ledger entry after run", jobID)
	}
	if recorded.Outcome != outcome {
		return fmt.Errorf("job %s: instrument says %s, outcome was %s", jobID, recorded.Outcome, outcome)
	}
	return nil
}

func latestExecution(st instrument.Status, jobID string) (instrument.Execution, bool) {
	for i := len(st.Executions) - 1; i >= 0; i-- {
		if st.Executions[i].JobID == jobID {
			return st.Executions[i], true
		}
	}
	return instrument.Execution{}, false
}

// resultFor is the only place an instrument outcome becomes a published status.
func resultFor(in Instrument, cmd JobCommand, outcome, errMsg string) (JobResult, error) {
	res := JobResult{
		JobID:    cmd.JobID,
		RunID:    cmd.RunID,
		StepName: cmd.StepName,
		Device:   in.DeviceID(),
	}
	switch outcome {
	case instrument.OutcomeCompleted:
		res.Status = "completed"
	case instrument.OutcomeFailed:
		res.Status = "failed"
		res.Error = errMsg
		res.Retryable = in.FailuresRetryable()
	case instrument.OutcomeHung:
		res.Status = "hung"
		res.Error = errMsg
	default:
		return JobResult{}, fmt.Errorf("job %s: previous execution ended %s", cmd.JobID, outcome)
	}
	return res, nil
}

func publishResult(ctx context.Context, pub Publisher, res JobResult) error {
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return pub.Publish(ctx, resultSubject(res.Device), data)
}

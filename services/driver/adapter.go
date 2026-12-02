package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
)

const busyRetryDelay = 10 * time.Second

var errDataNotRecoverable = errors.New("job already completed with data, bytes not recoverable")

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
	cons, err := js.CreateOrUpdateConsumer(ctx, "LAB_COMMANDS", jetstream.ConsumerConfig{
		Durable:       "driver-" + inst.DeviceID(),
		FilterSubject: "lab.command." + inst.DeviceID(),
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       5 * time.Minute,
		MaxDeliver:    -1,
	})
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
	Duration() time.Duration
	FailuresRetryable() bool
	ProducesData() bool
}

// Publisher stores a result in JetStream and returns its ack.
type Publisher interface {
	Publish(ctx context.Context, subject string, data []byte) (*jetstream.PubAck, error)
}

// Store keeps measurement data and returns its ref.
type Store interface {
	Put(ctx context.Context, key string, data []byte) (string, error)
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
		err = handleCommand(ctx, in, pub, store, cmd)
		switch {
		case err == nil:
			d.Ack()
		case errors.Is(err, instrument.ErrBusy):
			log.Printf("driver %s: job %s waits for the instrument", in.DeviceID(), cmd.JobID)
			d.Nak(busyRetryDelay)
		default:
			log.Printf("driver %s: job %s: %v", in.DeviceID(), cmd.JobID, err)
		}
	})
	if err != nil {
		return err
	}
	defer stop()
	<-ctx.Done()
	return ctx.Err()
}

func validateCommand(data []byte) (JobCommand, error) {
	var cmd JobCommand
	if err := json.Unmarshal(data, &cmd); err != nil {
		return JobCommand{}, fmt.Errorf("unreadable command: %w", err)
	}
	if cmd.JobID == "" {
		return JobCommand{}, errors.New("missing job_id")
	}
	if cmd.RunID == "" {
		return JobCommand{}, errors.New("missing run_id")
	}
	if cmd.StepName == "" {
		return JobCommand{}, errors.New("missing step_name")
	}
	if cmd.Device == "" {
		return JobCommand{}, errors.New("missing device")
	}
	return cmd, nil
}

type JobCommand struct {
	JobID    string `json:"job_id"`
	RunID    string `json:"run_id"`
	StepName string `json:"step_name"`
	Device   string `json:"device"`
}

type JobResult struct {
	JobID     string `json:"job_id"`
	RunID     string `json:"run_id"`
	StepName  string `json:"step_name"`
	Device    string `json:"device"`
	Status    string `json:"status"`
	Error     string `json:"error,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
	DataRef   string `json:"data_ref,omitempty"`
}

func latestExecution(st instrument.Status, jobID string) (instrument.Execution, bool) {
	for i := len(st.Executions) - 1; i >= 0; i-- {
		if st.Executions[i].JobID == jobID {
			return st.Executions[i], true
		}
	}
	return instrument.Execution{}, false
}

func reconcile(in Instrument, jobID string, out instrument.Outcome) error {
	want := instrument.OutcomeCompleted
	if out.Error != "" {
		want = instrument.OutcomeFailed
	}
	e, ok := latestExecution(in.Status(), jobID)
	if !ok {
		return fmt.Errorf("job %s: no ledger entry after run", jobID)
	}
	if e.Outcome != want {
		return fmt.Errorf("job %s: instrument says %s, outcome was %s", jobID, e.Outcome, want)
	}
	return nil
}

// handleCommand runs one job on the instrument and publishes its result.
// A job the ledger already has is answered from the ledger, not run again.
func handleCommand(ctx context.Context, in Instrument, pub Publisher, store Store, cmd JobCommand) error {
	st := in.Status()
	if st.Busy {
		return fmt.Errorf("%w: %s is busy with %s", instrument.ErrBusy, in.DeviceID(), st.CurrentJobID)
	}
	if e, ok := latestExecution(st, cmd.JobID); ok {
		return replay(ctx, in, pub, cmd, e)
	}

	job := instrument.Job{JobID: cmd.JobID, RunID: cmd.RunID, StepName: cmd.StepName}
	out, err := in.Run(ctx, job)
	if err != nil {
		return err
	}
	if err := reconcile(in, cmd.JobID, out); err != nil {
		return err
	}

	res := newResult(in, cmd, "completed")
	if out.Error != "" {
		res.Status = "failed"
		res.Error = out.Error
		res.Retryable = in.FailuresRetryable()
	} else if len(out.Data) > 0 {
		key := fmt.Sprintf("runs/%s/steps/%s/%s", cmd.RunID, cmd.StepName, cmd.JobID)
		ref, err := store.Put(ctx, key, out.Data)
		if err != nil {
			return err
		}
		res.DataRef = ref
	}
	return publishResult(ctx, pub, res)
}

// replay answers a command for a job the ledger already holds.
func replay(ctx context.Context, in Instrument, pub Publisher, cmd JobCommand, e instrument.Execution) error {
	switch {
	case e.Outcome == instrument.OutcomeCompleted && e.DataSHA256 != nil:
		return errDataNotRecoverable
	case e.Outcome == instrument.OutcomeCompleted:
		return publishResult(ctx, pub, newResult(in, cmd, "completed"))
	case e.Outcome == instrument.OutcomeFailed:
		res := newResult(in, cmd, "failed")
		res.Error = e.Error
		res.Retryable = in.FailuresRetryable()
		return publishResult(ctx, pub, res)
	default:
		return fmt.Errorf("job %s: previous execution ended %s", cmd.JobID, e.Outcome)
	}
}

func newResult(in Instrument, cmd JobCommand, status string) JobResult {
	return JobResult{
		JobID:    cmd.JobID,
		RunID:    cmd.RunID,
		StepName: cmd.StepName,
		Device:   in.DeviceID(),
		Status:   status,
	}
}

func publishResult(ctx context.Context, pub Publisher, res JobResult) error {
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	_, err = pub.Publish(ctx, "lab.result."+res.Device, data)
	return err
}

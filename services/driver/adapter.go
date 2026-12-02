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
		MaxDeliver:    5,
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

func reconcile(in Instrument, jobID string, out instrument.Outcome) error {
	want := instrument.OutcomeCompleted
	if out.Error != "" {
		want = instrument.OutcomeFailed
	}
	st := in.Status()
	for i := len(st.Executions) - 1; i >= 0; i-- {
		e := st.Executions[i]
		if e.JobID != jobID {
			continue
		}
		if e.Outcome != want {
			return fmt.Errorf("job %s: instrument says %s, outcome was %s", jobID, e.Outcome, want)
		}
		return nil
	}
	return fmt.Errorf("job %s: no ledger entry after run", jobID)
}

// handleCommand runs one job on the instrument and publishes its result.
// It refuses to start if the instrument is busy.
func handleCommand(ctx context.Context, in Instrument, pub Publisher, store Store, cmd JobCommand) error {
	if st := in.Status(); st.Busy {
		return fmt.Errorf("%w: %s is busy with %s", instrument.ErrBusy, in.DeviceID(), st.CurrentJobID)
	}

	job := instrument.Job{JobID: cmd.JobID, RunID: cmd.RunID, StepName: cmd.StepName}
	out, err := in.Run(ctx, job)
	if err != nil {
		return err
	}
	if err := reconcile(in, cmd.JobID, out); err != nil {
		return err
	}

	res := JobResult{
		JobID:    cmd.JobID,
		RunID:    cmd.RunID,
		StepName: cmd.StepName,
		Device:   in.DeviceID(),
		Status:   "completed",
	}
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

	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	_, err = pub.Publish(ctx, "lab.result."+res.Device, data)
	return err
}

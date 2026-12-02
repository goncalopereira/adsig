package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
)

// Serve is the driver side of the work. This file is yours.
//
// It connects one instrument to the rest of the system. It is called once when
// the driver process starts, and is expected to run until ctx ends. Keep the
// name and the signature.
//
// The instrument is in instrument/instrument.go. Read it, but do not change it.
func Serve(ctx context.Context, inst *instrument.Instrument, nc *nats.Conn, st *storage.Storage) error {
	return serveWith(ctx, natsSubscriber{nc: nc}, "lab.command."+inst.DeviceID(), inst, natsPublisher{nc: nc}, st)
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

// Publisher sends a result to NATS.
type Publisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
}

// Store keeps measurement data and returns its ref.
type Store interface {
	Put(ctx context.Context, key string, data []byte) (string, error)
}

var (
	_ Instrument = (*instrument.Instrument)(nil)
)

func serveWith(ctx context.Context, subs subscriber, subject string, in Instrument, pub Publisher, store Store) error {
	sub, err := subs.Subscribe(subject, commandHandler(ctx, in, pub, store))
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	<-ctx.Done()
	return ctx.Err()
}

func commandHandler(ctx context.Context, in Instrument, pub Publisher, store Store) nats.MsgHandler {
	return func(m *nats.Msg) {
		var cmd JobCommand
		if err := json.Unmarshal(m.Data, &cmd); err != nil {
			log.Printf("driver %s: dropping unreadable command: %v", in.DeviceID(), err)
			return
		}
		if err := handleCommand(ctx, in, pub, store, cmd); err != nil {
			log.Printf("driver %s: job %s: %v", in.DeviceID(), cmd.JobID, err)
		}
	}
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

// handleCommand runs one job on the instrument and publishes its result.
// It refuses to start if the instrument is busy.
func handleCommand(ctx context.Context, in Instrument, pub Publisher, store Store, cmd JobCommand) error {
	if st := in.Status(); st.Busy {
		return fmt.Errorf("%s is busy with %s", in.DeviceID(), st.CurrentJobID)
	}

	job := instrument.Job{JobID: cmd.JobID, RunID: cmd.RunID, StepName: cmd.StepName}
	out, err := in.Run(ctx, job)
	if err != nil {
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
	return pub.Publish(ctx, "lab.result."+res.Device, data)
}

package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
)

// ErrRunNotFound is returned when there is no run with that id. The API turns
// it into a 404.
var ErrRunNotFound = errors.New("run not found")

// ErrNotImplemented is turned into a 501 by the API.
var ErrNotImplemented = errors.New("not implemented")

// Executor is the executor side of the work. This file is yours.
//
// The API calls the methods below and reports what they return. Keep their
// names and signatures, and keep RunView as it is. Everything else -- how runs
// move forward, what goes over NATS, what is stored where -- is yours.
//
// The drivers' side is services/driver/adapter.go.
type Executor struct {
	nc      *nats.Conn
	storage *storage.Storage
	repo    stepRepo
	pub     commandPublisher
}

func NewExecutor(db *sql.DB, nc *nats.Conn, st *storage.Storage) *Executor {
	return &Executor{nc: nc, storage: st, repo: pgRepo{db: db}}
}

// Start is called once, when the executor process starts. It creates the
// streams the drivers talk over.
func (e *Executor) Start(ctx context.Context) error {
	js, err := jetstream.New(e.nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}
	for _, cfg := range []jetstream.StreamConfig{
		{Name: commandStreamName, Subjects: []string{commandSubject + ">"}, Retention: jetstream.WorkQueuePolicy},
		{Name: resultStreamName, Subjects: []string{"lab.result.>"}},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	e.pub = jsCommandPublisher{js: js}
	log.Printf("executor: started, streams ready, but nothing consumes results yet")
	return nil
}

// Close is called once, when the executor process stops.
func (e *Executor) Close() {}

func (e *Executor) CreateRun(ctx context.Context, workflowName string, steps []StepTemplate) (RunView, error) {
	runID := "run-" + randomHex(6)
	if err := e.repo.InsertRun(ctx, runID, workflowName, steps); err != nil {
		return RunView{}, err
	}
	return e.GetRun(ctx, runID)
}

// StartRun moves a pending run to running and dispatches the steps that can start.
// A run that is not pending is returned as it is.
func (e *Executor) StartRun(ctx context.Context, runID string) (RunView, error) {
	started, err := e.repo.SetRunStatus(ctx, runID, RunPending, RunRunning)
	if err != nil {
		return RunView{}, fmt.Errorf("start run %s: %w", runID, err)
	}
	if started {
		if err := e.dispatchReady(ctx, runID); err != nil {
			return RunView{}, err
		}
	}
	return e.GetRun(ctx, runID)
}

func (e *Executor) CancelRun(ctx context.Context, runID string) (RunView, error) {
	// TODO
	return RunView{}, fmt.Errorf("cancel: %w", ErrNotImplemented)
}

func (e *Executor) GetRun(ctx context.Context, runID string) (RunView, error) {
	run, found, err := e.repo.FindRun(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	if !found {
		return RunView{}, ErrRunNotFound
	}
	steps, err := e.repo.ListSteps(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	return runView(run, steps), nil
}

func (e *Executor) ListRuns(ctx context.Context) ([]RunView, error) {
	ids, err := e.repo.ListRunIDs(ctx)
	if err != nil {
		return nil, err
	}
	runs := []RunView{}
	for _, id := range ids {
		rv, err := e.GetRun(ctx, id)
		if err != nil {
			return nil, err
		}
		runs = append(runs, rv)
	}
	return runs, nil
}

func runView(run runRecord, steps []stepRecord) RunView {
	rv := RunView{
		ID:           run.ID,
		WorkflowName: run.WorkflowName,
		Status:       run.Status,
		CreatedAt:    run.CreatedAt,
		StartedAt:    run.StartedAt,
		FinishedAt:   run.FinishedAt,
		Steps:        []StepView{},
	}
	for _, s := range steps {
		rv.Steps = append(rv.Steps, StepView{
			Name:       s.Name,
			DeviceID:   s.DeviceID,
			DependsOn:  s.DependsOn,
			Status:     s.Status,
			StartedAt:  s.StartedAt,
			FinishedAt: s.FinishedAt,
			Error:      s.Error,
			DataRef:    s.DataRef,
		})
	}
	return rv
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand: %v", err))
	}
	return hex.EncodeToString(b)
}

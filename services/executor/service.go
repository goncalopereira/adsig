package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"github.com/nats-io/nats.go"

	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
)

// ErrRunNotFound is returned when there is no run with that id. The API turns
// it into a 404.
var ErrRunNotFound = errors.New("run not found")

// ErrNotImplemented is turned into a 501 by the API.
var ErrNotImplemented = errors.New("not implemented")

var errNotStarted = errors.New("executor not started")

// Executor is the executor side of the work. This file is yours.
//
// The API calls the methods below and reports what they return. Keep their
// names and signatures, and keep RunView as it is. Everything else -- how runs
// move forward, what goes over NATS, what is stored where -- is yours.
//
// The drivers' side is services/driver/adapter.go.
type Executor struct {
	nc          *nats.Conn
	storage     *storage.Storage
	repo        stepRepo
	pub         bus.Publisher
	stopResults func()
}

func NewExecutor(db *sql.DB, nc *nats.Conn, st *storage.Storage) *Executor {
	return &Executor{nc: nc, storage: st, repo: pgRepo{db: db}}
}

// Start is called once, when the executor process starts. It creates the
// streams the drivers talk over, and starts consuming their results.
func (e *Executor) Start(ctx context.Context) error {
	js, err := connectStreams(ctx, e.nc)
	if err != nil {
		return err
	}
	e.pub = bus.JetStreamPublisher{JS: js}
	stop, err := subscribeResults(ctx, js, e.handleResult)
	if err != nil {
		return err
	}
	e.stopResults = stop
	log.Printf("executor: started, consuming results")
	return nil
}

// Close is called once, when the executor process stops.
func (e *Executor) Close() {
	if e.stopResults != nil {
		e.stopResults()
	}
}

func (e *Executor) CreateRun(ctx context.Context, workflowName string, steps []StepTemplate) (RunView, error) {
	runID := "run-" + randomHex(6)
	if err := e.repo.InsertRun(ctx, runID, workflowName, steps); err != nil {
		return RunView{}, err
	}
	return e.GetRun(ctx, runID)
}

// StartRun moves a pending run to running, then dispatches every step that can start.
// Calling it again on a running run dispatches whatever is still ready, so a failed
// dispatch is retried by calling StartRun again. Finished runs are returned unchanged.
func (e *Executor) StartRun(ctx context.Context, runID string) (RunView, error) {
	if e.pub == nil {
		return RunView{}, errNotStarted
	}
	if _, err := e.repo.SetRunStatus(ctx, runID, RunPending, RunRunning); err != nil {
		return RunView{}, fmt.Errorf("start run %s: %w", runID, err)
	}
	if err := e.advance(ctx, runID); err != nil {
		return RunView{}, err
	}
	return e.GetRun(ctx, runID)
}

func (e *Executor) CancelRun(ctx context.Context, runID string) (RunView, error) {
	// TODO
	return RunView{}, fmt.Errorf("cancel: %w", ErrNotImplemented)
}

func (e *Executor) GetRun(ctx context.Context, runID string) (RunView, error) {
	rv, found, err := e.repo.FindRun(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	if !found {
		return RunView{}, ErrRunNotFound
	}
	rv.Steps, err = e.repo.ListSteps(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	return rv, nil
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

// stepStates converts a run's API steps to the scheduler's input.
func stepStates(rv RunView) []StepState {
	states := make([]StepState, len(rv.Steps))
	for i, s := range rv.Steps {
		states[i] = StepState{Name: s.Name, DeviceID: s.DeviceID, DependsOn: s.DependsOn, Status: s.Status}
	}
	return states
}

// advance asks Decide what to do next for a running run, and carries it out.
// A failure stops it partway; calling advance again finishes the work, since
// starts only apply to steps that are still pending.
func (e *Executor) advance(ctx context.Context, runID string) error {
	rv, err := e.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if rv.Status != RunRunning {
		return nil
	}
	d, err := Decide(runID, stepStates(rv))
	if err != nil {
		return err
	}
	return e.applyDecision(ctx, runID, d)
}

// applyDecision carries out a decision: each start is marked running and its
// command published, then the run's status is set.
func (e *Executor) applyDecision(ctx context.Context, runID string, d Decision) error {
	for _, s := range d.Starts {
		if err := e.startStep(ctx, runID, s); err != nil {
			return err
		}
	}
	if d.RunStatus == "" {
		return nil
	}
	_, err := e.repo.SetRunStatus(ctx, runID, RunRunning, d.RunStatus)
	return err
}

// startStep marks one step running, then publishes its command. The conditional
// update means a step is started at most once.
func (e *Executor) startStep(ctx context.Context, runID string, s StartedStep) error {
	marked, err := e.repo.SetStepStatus(ctx, runID, s.Name, StepPending, StepRunning)
	if err != nil {
		return fmt.Errorf("mark %s running: %w", s.Name, err)
	}
	if !marked {
		return nil
	}
	if err := e.pub.Publish(ctx, s.Subject, s.Payload); err != nil {
		// Put the step back so the next advance can try again.
		if _, revertErr := e.repo.SetStepStatus(ctx, runID, s.Name, StepRunning, StepPending); revertErr != nil {
			return fmt.Errorf("publish %s: %v; revert: %w", s.Name, err, revertErr)
		}
		return fmt.Errorf("publish %s: %w", s.Name, err)
	}
	return nil
}

// stepOutcome maps a driver's result status to a step status. ok is false for a
// status this executor does not know.
func stepOutcome(driverStatus string) (status string, ok bool) {
	switch driverStatus {
	case messages.StatusCompleted:
		return StepCompleted, true
	case messages.StatusFailed, messages.StatusHung, messages.StatusDataLost:
		return StepFailed, true
	}
	return "", false
}

// handleResult records one driver result on its step, then advances the run.
// Unreadable results and unknown statuses are dropped, since redelivering them would never help.
func (e *Executor) handleResult(ctx context.Context, data []byte) error {
	var res messages.JobResult
	if err := json.Unmarshal(data, &res); err != nil {
		log.Printf("executor: dropping unreadable result: %v", err)
		return nil
	}
	status, ok := stepOutcome(res.Status)
	if !ok {
		log.Printf("executor: dropping result with unknown status %q", res.Status)
		return nil
	}
	// A result for a step that is no longer running changes nothing, but the run
	// still advances, so a retry after a failed dispatch can finish the work.
	if _, err := e.repo.SetStepResult(ctx, res.RunID, res.StepName, status, res.Error, res.DataRef); err != nil {
		return err
	}
	return e.advance(ctx, res.RunID)
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand: %v", err))
	}
	return hex.EncodeToString(b)
}

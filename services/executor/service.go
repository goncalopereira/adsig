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
	"os"
	"time"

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
	// wake tells the relay that new outbox rows exist. It holds at most one signal.
	wake      chan struct{}
	stopRelay func()
	relayDone chan struct{}
}

func NewExecutor(db *sql.DB, nc *nats.Conn, st *storage.Storage) *Executor {
	return &Executor{nc: nc, storage: st, repo: pgRepo{db: db}, wake: make(chan struct{}, 1)}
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
	relayCtx, cancel := context.WithCancel(context.Background())
	e.stopRelay = cancel
	e.relayDone = make(chan struct{})
	go e.runRelay(relayCtx)
	log.Printf("executor: started, consuming results")
	return nil
}

// Close is called once, when the executor process stops.
func (e *Executor) Close() {
	if e.stopResults != nil {
		e.stopResults()
	}
	if e.stopRelay != nil {
		e.stopRelay()
		<-e.relayDone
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

// CancelRun cancels a pending or running run. Its pending and running steps are
// cancelled too. Nothing is sent to the drivers: an instrument cannot be stopped
// once it has started, so its work finishes and its result is ignored. A finished
// run is returned unchanged.
func (e *Executor) CancelRun(ctx context.Context, runID string) (RunView, error) {
	rv, err := e.GetRun(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	if rv.Status != RunPending && rv.Status != RunRunning {
		return rv, nil
	}
	if _, err := e.repo.CancelRun(ctx, runID); err != nil {
		return RunView{}, fmt.Errorf("cancel run %s: %w", runID, err)
	}
	return e.GetRun(ctx, runID)
}

func (e *Executor) GetRun(ctx context.Context, runID string) (RunView, error) {
	row, found, err := e.repo.FindRun(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	if !found {
		return RunView{}, ErrRunNotFound
	}
	rows, err := e.repo.ListSteps(ctx, runID)
	if err != nil {
		return RunView{}, err
	}
	return toRunView(row, rows), nil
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
	now := time.Now()
	d := Decide(stepStates(withoutWaiting(rv, now)))
	if anyWaiting(rv, now) {
		// A step is holding for its retry: the run is not finished, even if
		// nothing else is left to do.
		d.RunStatus = ""
	}
	return e.applyDecision(ctx, runID, d)
}

// advanceDue advances every run with a retry whose wait has passed.
func (e *Executor) advanceDue(ctx context.Context) error {
	ids, err := e.repo.DueRetries(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := e.advance(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// applyDecision records a decision. Its commands are sent by the relay, which
// is woken once the rows are committed.
func (e *Executor) applyDecision(ctx context.Context, runID string, d Decision) error {
	rows, err := e.repo.ApplyDecision(ctx, runID, d)
	if err != nil {
		return fmt.Errorf("apply decision for %s: %w", runID, err)
	}
	if len(rows) > 0 {
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// dispatchPending sends the outbox rows that are waiting, in order. The relay
// calls it; a failure leaves the rows for the next pass.
func (e *Executor) dispatchPending(ctx context.Context) error {
	if e.pub == nil {
		return errNotStarted
	}
	return e.repo.DrainOutbox(ctx, outboxBatch, func(row outboxRow) error {
		payload, err := json.Marshal(toJobCommand(row))
		if err != nil {
			return fmt.Errorf("encode %s: %w", row.StepName, err)
		}
		if err := e.pub.Publish(ctx, messages.CommandSubject(row.DeviceID), payload); err != nil {
			return fmt.Errorf("publish %s: %w", row.StepName, err)
		}
		return nil
	})
}

// maxAttempts is how many times a step may run. A retryable failure within the
// limit starts the next attempt; a failure at the limit fails the step.
const maxAttempts = 3

// defaultRetryDelay matches the default hang duration of the drivers.
const defaultRetryDelay = 30 * time.Second

// retryDelay is how long a step waits after a retryable failure before its next
// attempt. It is the hang duration (HANG_DURATION), so a hung instrument has
// time to free itself first. The wait is one value for every device.
var retryDelay = mustRetryDelay()

func mustRetryDelay() time.Duration {
	d, err := retryWait(os.Getenv("HANG_DURATION"))
	if err != nil {
		return defaultRetryDelay
	}
	return d
}

// retryWait parses HANG_DURATION. Unset means the default; a value that is set
// but unusable is an error, which ValidateRetryWait reports at startup.
func retryWait(raw string) (time.Duration, error) {
	if raw == "" {
		return defaultRetryDelay, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("HANG_DURATION must be a duration such as 30s, got %q", raw)
	}
	if d <= 0 {
		return 0, fmt.Errorf("HANG_DURATION must be positive, got %q", raw)
	}
	return d, nil
}

// ValidateRetryWait returns an error if HANG_DURATION is set to something unusable.
func ValidateRetryWait() error {
	_, err := retryWait(os.Getenv("HANG_DURATION"))
	return err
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
	to := status
	if status == StepFailed && retryable(res) && res.Attempt < maxAttempts {
		to = StepPending
	}
	if _, err := e.repo.SetStepResult(ctx, res.RunID, res.StepName, res.Attempt, to, res.Error, res.DataRef); err != nil {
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

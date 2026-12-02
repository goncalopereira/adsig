package mocks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/stretchr/testify/mock"
)

// State is one instrument state as seen through Status().
type State string

// PlateData is the measurement the plate reader mock returns for a completed job.
var PlateData = []byte("well,absorbance\n")

const (
	StateIdle      State = "idle"
	StateRunning   State = "running"
	StateCompleted State = "completed"
	StateFailed    State = "failed"
	StateHung      State = "hung"
)

type Instrument struct {
	mock.Mock
	t            *testing.T
	deviceID     string
	producesData bool
	ledger       *Ledger
}

type Options struct {
	DeviceID          string
	Duration          time.Duration
	FailuresRetryable bool
	ProducesData      bool
}

// New returns a mock with the fixed device config set.
// Expectations are added with ExpectStates and ExpectRun, and checked at test cleanup.
func New(t *testing.T, opts Options) *Instrument {
	t.Helper()
	m := &Instrument{t: t, deviceID: opts.DeviceID, producesData: opts.ProducesData, ledger: NewLedger()}
	m.On("DeviceID").Return(opts.DeviceID).Maybe()
	m.On("Duration").Return(opts.Duration).Maybe()
	m.On("FailuresRetryable").Return(opts.FailuresRetryable).Maybe()
	m.On("ProducesData").Return(opts.ProducesData).Maybe()
	t.Cleanup(func() { m.AssertExpectations(t) })
	return m
}

// ExpectStates queues Status() results for job, one per call, built from the
// states in order. Idle after a finished job carries that job's execution, as
// the ledger does. A call beyond the queue fails the test.
func (m *Instrument) ExpectStates(job instrument.Job, states ...State) *Instrument {
	var execs []instrument.Execution
	for _, s := range states {
		switch s {
		case StateIdle:
			m.On("Status").Return(m.status(false, "", execs)).Once()
		case StateRunning:
			execs = []instrument.Execution{m.execution(job, instrument.OutcomeRunning)}
			m.ledger.Record(execs[0])
			m.On("Status").Return(m.status(true, job.JobID, execs)).Once()
		case StateCompleted:
			execs = m.finish(job, instrument.OutcomeCompleted)
			m.On("Status").Return(m.status(false, "", execs)).Once()
		case StateFailed:
			execs = m.finish(job, instrument.OutcomeFailed)
			m.On("Status").Return(m.status(false, "", execs)).Once()
		case StateHung:
			execs = m.finish(job, instrument.OutcomeHung)
			m.On("Status").Return(m.status(false, "", execs)).Once()
		default:
			m.t.Fatalf("unknown state %q", s)
		}
	}
	return m
}

// Ledger returns the in-memory ledger that ExpectStates writes to.
func (m *Instrument) Ledger() *Ledger {
	return m.ledger
}

func (m *Instrument) finish(job instrument.Job, outcome string) []instrument.Execution {
	e := m.execution(job, outcome)
	m.ledger.Record(e)
	return []instrument.Execution{e}
}

// ExpectRun queues one Run call for job, returning out and err.
func (m *Instrument) ExpectRun(job instrument.Job, out instrument.Outcome, err error) *Instrument {
	m.On("Run", mock.Anything, job).Return(out, err).Once()
	return m
}

func (m *Instrument) status(busy bool, currentJobID string, execs []instrument.Execution) instrument.Status {
	return instrument.Status{
		DeviceID:     m.deviceID,
		Busy:         busy,
		CurrentJobID: currentJobID,
		Executions:   execs,
	}
}

func (m *Instrument) execution(job instrument.Job, outcome string) instrument.Execution {
	e := instrument.Execution{
		ExecutionID: "exec-" + job.JobID,
		JobID:       job.JobID,
		RunID:       job.RunID,
		StepName:    job.StepName,
		Outcome:     outcome,
	}
	switch outcome {
	case instrument.OutcomeCompleted:
		if m.producesData {
			sum := sha256.Sum256(PlateData)
			h := hex.EncodeToString(sum[:])
			e.DataSHA256 = &h
		}
	case instrument.OutcomeFailed:
		e.Error = "instrument error during " + job.StepName
	case instrument.OutcomeHung:
		e.Error = "instrument hung"
	}
	return e
}

func (m *Instrument) Run(ctx context.Context, job instrument.Job) (instrument.Outcome, error) {
	args := m.Called(ctx, job)
	return args.Get(0).(instrument.Outcome), args.Error(1)
}

func (m *Instrument) Status() instrument.Status {
	return m.Called().Get(0).(instrument.Status)
}

func (m *Instrument) DeviceID() string {
	return m.Called().String(0)
}

func (m *Instrument) Duration() time.Duration {
	return m.Called().Get(0).(time.Duration)
}

func (m *Instrument) FailuresRetryable() bool {
	return m.Called().Bool(0)
}

func (m *Instrument) ProducesData() bool {
	return m.Called().Bool(0)
}

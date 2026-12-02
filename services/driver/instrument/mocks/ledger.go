package mocks

import (
	"sync"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
)

// Ledger is an in-memory stand-in for the instrument's on-disk ledger.
// Entries are kept in the order they were first recorded, and each execution
// is updated in place, as the real ledger is appended to on each change.
type Ledger struct {
	mu      sync.Mutex
	order   []string
	entries map[string]instrument.Execution
	lines   []instrument.Execution
}

func NewLedger() *Ledger {
	return &Ledger{entries: map[string]instrument.Execution{}}
}

// Record appends one ledger line for the execution's current state.
func (l *Ledger) Record(e instrument.Execution) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.entries[e.ExecutionID]; !ok {
		l.order = append(l.order, e.ExecutionID)
	}
	l.entries[e.ExecutionID] = e
	l.lines = append(l.lines, e)
}

// Lines returns every line recorded, in order, including the running entry
// and the terminal entry for each execution.
func (l *Ledger) Lines() []instrument.Execution {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]instrument.Execution, len(l.lines))
	copy(out, l.lines)
	return out
}

// Executions returns the latest state of each execution, in order.
func (l *Ledger) Executions() []instrument.Execution {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]instrument.Execution, 0, len(l.order))
	for _, id := range l.order {
		out = append(out, l.entries[id])
	}
	return out
}

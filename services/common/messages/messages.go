// Package messages is the contract between the executor and the drivers: the
// stream names, the subjects, and the JSON they exchange.
package messages

const (
	CommandStream = "LAB_COMMANDS"
	ResultStream  = "LAB_RESULTS"

	CommandFilter = "lab.command.>"
	ResultFilter  = "lab.result.>"

	commandPrefix = "lab.command."
	resultPrefix  = "lab.result."
)

func CommandSubject(device string) string {
	return commandPrefix + device
}

func ResultSubject(device string) string {
	return resultPrefix + device
}

// Result statuses reported by a driver.
const (
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusHung      = "hung"
	StatusDataLost  = "data_lost"
)

// JobCommand is sent by the executor to a driver.
type JobCommand struct {
	JobID    string `json:"job_id"`
	RunID    string `json:"run_id"`
	StepName string `json:"step_name"`
	Device   string `json:"device"`
	// Attempt numbers the try at this step, from 1. JobID includes it.
	Attempt int `json:"attempt"`
}

// JobResult is sent by a driver to the executor.
type JobResult struct {
	JobID     string `json:"job_id"`
	RunID     string `json:"run_id"`
	StepName  string `json:"step_name"`
	Device    string `json:"device"`
	Status    string `json:"status"`
	Error     string `json:"error,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
	DataRef   string `json:"data_ref,omitempty"`
	// Attempt is the attempt the command asked for, echoed back so the executor
	// can ignore results from attempts that have been superseded.
	Attempt int `json:"attempt"`
}

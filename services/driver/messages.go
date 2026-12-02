package main

import "fmt"

const (
	commandStream = "LAB_COMMANDS"
	commandPrefix = "lab.command."
	resultPrefix  = "lab.result."
)

func commandSubject(device string) string {
	return commandPrefix + device
}

func resultSubject(device string) string {
	return resultPrefix + device
}

// dataKey is where a job's measurement is stored. The executor and checks rely on this layout.
func dataKey(cmd JobCommand) string {
	return fmt.Sprintf("runs/%s/steps/%s/%s", cmd.RunID, cmd.StepName, cmd.JobID)
}

type JobCommand struct {
	JobID    string `json:"job_id"`
	RunID    string `json:"run_id"`
	StepName string `json:"step_name"`
	Device   string `json:"device"`
}

// Result statuses published on lab.result.<device>.
const (
	statusCompleted = "completed"
	statusFailed    = "failed"
	statusHung      = "hung"
	statusDataLost  = "data_lost"
)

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

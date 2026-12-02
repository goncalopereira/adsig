package main

import (
	"fmt"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// The message types and subjects are shared with the executor.
type (
	JobCommand = messages.JobCommand
	JobResult  = messages.JobResult
)

const (
	statusCompleted = messages.StatusCompleted
	statusFailed    = messages.StatusFailed
	statusHung      = messages.StatusHung
	statusDataLost  = messages.StatusDataLost
	commandStream   = messages.CommandStream
)

func commandSubject(device string) string {
	return messages.CommandSubject(device)
}

func resultSubject(device string) string {
	return messages.ResultSubject(device)
}

// dataKey is where a job's measurement is stored. The executor and checks rely on this layout.
func dataKey(cmd JobCommand) string {
	return fmt.Sprintf("runs/%s/steps/%s/%s", cmd.RunID, cmd.StepName, cmd.JobID)
}

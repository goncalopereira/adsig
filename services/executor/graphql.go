package main

import "context"

// runService is what the GraphQL resolvers need from the executor. These are
// the same calls the HTTP handlers make, so the two interfaces read the same
// record. Executor satisfies it; the resolvers never see the concrete type.
type runService interface {
	ListRuns(ctx context.Context) ([]RunView, error)
	GetRun(ctx context.Context, runID string) (RunView, error)
	CreateRun(ctx context.Context, workflowName string, steps []StepTemplate) (RunView, error)
	StartRun(ctx context.Context, runID string) (RunView, error)
	CancelRun(ctx context.Context, runID string) (RunView, error)
}

var _ runService = (*Executor)(nil)

// NewResolver builds the GraphQL resolvers over an executor. workflowsPath is
// read on each createRun and workflows query, as the HTTP API does.
func NewResolver(exec runService, workflowsPath string) *Resolver {
	return &Resolver{exec: exec, workflowsPath: workflowsPath}
}

// Resolver is the root of the GraphQL resolvers. gqlgen generates the methods
// in graphql_resolver.go; the fields live here, since gqlgen rewrites its file.
type Resolver struct {
	exec          runService
	workflowsPath string
}

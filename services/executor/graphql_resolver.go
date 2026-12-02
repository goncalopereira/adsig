package main

// THIS CODE WILL BE UPDATED WITH SCHEMA CHANGES. PREVIOUS IMPLEMENTATION FOR SCHEMA CHANGES WILL BE KEPT IN THE COMMENT SECTION. IMPLEMENTATION FOR UNCHANGED SCHEMA WILL BE KEPT.

import (
	"context"
)

// The Resolver type is declared in graphql.go, where its fields live.

// CreateRun is the resolver for the createRun field.
func (r *mutationResolver) CreateRun(ctx context.Context, workflowName *string) (*Run, error) {
	name := ""
	if workflowName != nil {
		name = *workflowName
	}
	set, err := loadWorkflowSet(r.workflowsPath)
	if err != nil {
		return nil, err
	}
	if name == "" {
		name = set.Default()
	}
	tmpl, err := set.Get(name)
	if err != nil {
		return nil, gqlErr("BAD_REQUEST", err.Error())
	}
	rv, err := r.exec.CreateRun(ctx, name, tmpl)
	if err != nil {
		return nil, toGQLError(err)
	}
	return toRun(rv), nil
}

// StartRun is the resolver for the startRun field.
func (r *mutationResolver) StartRun(ctx context.Context, id string) (*Run, error) {
	rv, err := r.exec.StartRun(ctx, id)
	if err != nil {
		return nil, toGQLError(err)
	}
	return toRun(rv), nil
}

// CancelRun is the resolver for the cancelRun field.
func (r *mutationResolver) CancelRun(ctx context.Context, id string) (*Run, error) {
	rv, err := r.exec.CancelRun(ctx, id)
	if err != nil {
		return nil, toGQLError(err)
	}
	return toRun(rv), nil
}

// Runs is the resolver for the runs field.
func (r *queryResolver) Runs(ctx context.Context) ([]*Run, error) {
	rvs, err := r.exec.ListRuns(ctx)
	if err != nil {
		return nil, toGQLError(err)
	}
	out := []*Run{}
	for _, rv := range rvs {
		out = append(out, toRun(rv))
	}
	return out, nil
}

// Run is the resolver for the run field.
func (r *queryResolver) Run(ctx context.Context, id string) (*Run, error) {
	rv, err := r.exec.GetRun(ctx, id)
	if err != nil {
		return nil, toGQLError(err)
	}
	return toRun(rv), nil
}

// Workflows is the resolver for the workflows field.
func (r *queryResolver) Workflows(ctx context.Context) ([]*Workflow, error) {
	set, err := loadWorkflowSet(r.workflowsPath)
	if err != nil {
		return nil, err
	}
	return toWorkflows(set)
}

// Timeline is the resolver for the timeline field.
func (r *queryResolver) Timeline(ctx context.Context, runID string) (*Timeline, error) {
	rv, err := r.exec.GetRun(ctx, runID)
	if err != nil {
		return nil, toGQLError(err)
	}
	return toTimeline(rv), nil
}

// Mutation returns MutationResolver implementation.
func (r *Resolver) Mutation() MutationResolver { return &mutationResolver{r} }

// Query returns QueryResolver implementation.
func (r *Resolver) Query() QueryResolver { return &queryResolver{r} }

type (
	mutationResolver struct{ *Resolver }
	queryResolver    struct{ *Resolver }
)

package main

// THIS CODE WILL BE UPDATED WITH SCHEMA CHANGES. PREVIOUS IMPLEMENTATION FOR SCHEMA CHANGES WILL BE KEPT IN THE COMMENT SECTION. IMPLEMENTATION FOR UNCHANGED SCHEMA WILL BE KEPT.

import (
	"context"
)

// The Resolver type is declared in graphql.go, where its fields live.

// CreateRun is the resolver for the createRun field.
func (r *mutationResolver) CreateRun(ctx context.Context, workflowName *string) (*Run, error) {
	panic("not implemented")
}

// StartRun is the resolver for the startRun field.
func (r *mutationResolver) StartRun(ctx context.Context, id string) (*Run, error) {
	panic("not implemented")
}

// CancelRun is the resolver for the cancelRun field.
func (r *mutationResolver) CancelRun(ctx context.Context, id string) (*Run, error) {
	panic("not implemented")
}

// Runs is the resolver for the runs field.
func (r *queryResolver) Runs(ctx context.Context) ([]*Run, error) {
	panic("not implemented")
}

// Run is the resolver for the run field.
func (r *queryResolver) Run(ctx context.Context, id string) (*Run, error) {
	panic("not implemented")
}

// Workflows is the resolver for the workflows field.
func (r *queryResolver) Workflows(ctx context.Context) ([]*Workflow, error) {
	panic("not implemented")
}

// Timeline is the resolver for the timeline field.
func (r *queryResolver) Timeline(ctx context.Context, runID string) (*Timeline, error) {
	panic("not implemented")
}

// Mutation returns MutationResolver implementation.
func (r *Resolver) Mutation() MutationResolver { return &mutationResolver{r} }

// Query returns QueryResolver implementation.
func (r *Resolver) Query() QueryResolver { return &queryResolver{r} }

type (
	mutationResolver struct{ *Resolver }
	queryResolver    struct{ *Resolver }
)

// !!! WARNING !!!
// The code below was going to be deleted when updating resolvers. It has been copied here so you have
// one last chance to move it out of harms way if you want. There are two reasons this happens:
//  - When renaming or deleting a resolver the old code will be put in here. You can safely delete
//    it when you're done.
//  - You have helper methods in this file. Move them out to keep these resolver files clean.
/*
	type Resolver struct{}
*/

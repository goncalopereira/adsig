package main

import (
	"context"
	"errors"
	"log"
	"net/http"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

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

// gqlErr is an error with a code the client can branch on.
func gqlErr(code, msg string) error {
	return &gqlerror.Error{Message: msg, Extensions: map[string]any{"code": code}}
}

// toGQLError maps an executor error to the code the HTTP API uses for the same
// condition. Anything else is logged in full and reported without detail, as
// writeError does.
func toGQLError(err error) error {
	switch {
	case errors.Is(err, ErrRunNotFound):
		return gqlErr("NOT_FOUND", "run not found")
	case errors.Is(err, errNotStarted):
		return gqlErr("FAILED_PRECONDITION", err.Error())
	default:
		log.Printf("graphql: %v", err)
		return gqlErr("INTERNAL", "internal error")
	}
}

func loadWorkflowSet(path string) (*WorkflowSet, error) {
	set, err := LoadWorkflows(path)
	if err != nil {
		return nil, gqlErr("INTERNAL", err.Error())
	}
	return set, nil
}

func toRun(rv RunView) *Run {
	run := &Run{
		ID:           rv.ID,
		WorkflowName: rv.WorkflowName,
		Status:       RunStatus(rv.Status),
		CreatedAt:    rv.CreatedAt,
		UpdatedAt:    rv.UpdatedAt,
		StartedAt:    rv.StartedAt,
		FinishedAt:   rv.FinishedAt,
		Steps:        []*Step{},
	}
	for _, st := range rv.Steps {
		run.Steps = append(run.Steps, &Step{
			Name:       st.Name,
			DeviceID:   st.DeviceID,
			DependsOn:  st.DependsOn,
			Status:     StepStatus(st.Status),
			StartedAt:  st.StartedAt,
			FinishedAt: st.FinishedAt,
			Error:      st.Error,
			DataRef:    st.DataRef,
		})
	}
	return run
}

// toTimeline computes the same offsets as GET /runs/{id}/timeline, using the
// same helper, so the two cannot disagree.
func toTimeline(rv RunView) *Timeline {
	origin := rv.CreatedAt
	if rv.StartedAt != nil {
		origin = *rv.StartedAt
	}
	tl := &Timeline{
		RunID:           rv.ID,
		Status:          RunStatus(rv.Status),
		TotalDurationMs: toInt(offsetMs(rv.FinishedAt, origin)),
		Steps:           []*TimelineStep{},
	}
	for _, st := range rv.Steps {
		tl.Steps = append(tl.Steps, &TimelineStep{
			Name:          st.Name,
			DeviceID:      st.DeviceID,
			Status:        StepStatus(st.Status),
			DependsOn:     st.DependsOn,
			StartOffsetMs: toInt(offsetMs(st.StartedAt, origin)),
			EndOffsetMs:   toInt(offsetMs(st.FinishedAt, origin)),
			Error:         st.Error,
			DataRef:       st.DataRef,
		})
	}
	return tl
}

func toInt(ms *int64) *int {
	if ms == nil {
		return nil
	}
	v := int(*ms)
	return &v
}

func toWorkflows(set *WorkflowSet) ([]*Workflow, error) {
	out := []*Workflow{}
	for _, name := range set.Names() {
		steps, err := set.Get(name)
		if err != nil {
			return nil, toGQLError(err)
		}
		names := []string{}
		for _, st := range steps {
			names = append(names, st.Name)
		}
		out = append(out, &Workflow{Name: name, IsDefault: name == set.Default(), Steps: names})
	}
	return out, nil
}

// NewGraphQLHandler serves the schema at /graphql. Only POST is accepted: the
// client sends a query in the body, and there are no subscriptions to upgrade.
// Introspection is on, so tools can read the schema from the server.
func NewGraphQLHandler(r *Resolver) http.Handler {
	srv := handler.New(NewExecutableSchema(Config{Resolvers: r}))
	srv.AddTransport(transport.POST{})
	srv.Use(extension.Introspection{})
	return srv
}

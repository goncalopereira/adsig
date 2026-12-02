package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const testWorkflows = "../../config/workflows.yaml"

var testTime = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

// graphqlRepo stores a run created through InsertRun, which fakeRepo does not do.
type graphqlRepo struct{ *fakeRepo }

func (g *graphqlRepo) InsertRun(ctx context.Context, runID, workflowName string, steps []StepTemplate) error {
	g.run = runRow{ID: runID, WorkflowName: workflowName, Status: RunPending, CreatedAt: testTime}
	g.steps = nil
	for _, st := range steps {
		g.steps = append(g.steps, stepRow{Name: st.Name, DeviceID: st.DeviceID,
			DependsOn: append([]string{}, st.DependsOn...), Status: StepPending})
	}
	return nil
}

// failingRepo fails every read, to check that internal detail is not returned.
type failingRepo struct{ *fakeRepo }

func (f *failingRepo) FindRun(ctx context.Context, runID string) (runRow, bool, error) {
	return runRow{}, false, errors.New("disk on fire")
}

func newPublisher() *commonMocks.Publisher {
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	return pub
}

func newGraphQL(ex *Executor, workflowsPath string) http.Handler {
	return NewGraphQLHandler(NewResolver(ex, workflowsPath))
}

// gqlDo posts one query and returns its data and errors. GraphQL reports
// failures inside a 200 response, so the status is checked too.
func gqlDo(t *testing.T, h http.Handler, query string) (map[string]any, []map[string]any) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": query})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	var out struct {
		Data   map[string]any   `json:"data"`
		Errors []map[string]any `json:"errors"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	return out.Data, out.Errors
}

// errCode returns the code of the single error in a GraphQL response.
func errCode(t *testing.T, errs []map[string]any) string {
	t.Helper()
	require.Len(t, errs, 1)
	ext, ok := errs[0]["extensions"].(map[string]any)
	require.True(t, ok, "error has no extensions: %v", errs[0])
	return ext["code"].(string)
}

func TestGraphQLRuns(t *testing.T) {
	repo := &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunPending, CreatedAt: testTime}}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `{ runs { id status } }`)

	require.Empty(t, errs)
	require.Equal(t, []any{map[string]any{"id": "run-1", "status": "pending"}}, data["runs"])
}

func TestGraphQLRunNotFound(t *testing.T) {
	repo := &graphqlRepo{&fakeRepo{}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `{ run(id: "nope") { id } }`)

	require.Equal(t, "NOT_FOUND", errCode(t, errs))
	require.Nil(t, data["run"])
}

func TestGraphQLWorkflows(t *testing.T) {
	h := newGraphQL(&Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `{ workflows { name isDefault steps } }`)

	require.Empty(t, errs)
	flows := data["workflows"].([]any)
	require.NotEmpty(t, flows)
	first := flows[0].(map[string]any)
	require.Equal(t, true, first["isDefault"])
	require.NotEmpty(t, first["steps"])
}

func TestGraphQLCreateRunDefault(t *testing.T) {
	repo := &graphqlRepo{&fakeRepo{}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `mutation { createRun { workflowName status steps { name } } }`)

	require.Empty(t, errs)
	run := data["createRun"].(map[string]any)
	require.Equal(t, "PCR Amplification", run["workflowName"])
	require.Equal(t, "pending", run["status"])
	require.Len(t, run["steps"], 7)
}

func TestGraphQLCreateRunUnknownWorkflow(t *testing.T) {
	h := newGraphQL(&Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}, testWorkflows)

	_, errs := gqlDo(t, h, `mutation { createRun(workflowName: "nope") { id } }`)

	require.Equal(t, "BAD_REQUEST", errCode(t, errs))
}

func TestGraphQLStartRunBeforeStart(t *testing.T) {
	repo := &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunPending}}}
	h := newGraphQL(&Executor{repo: repo}, testWorkflows)

	_, errs := gqlDo(t, h, `mutation { startRun(id: "run-1") { status } }`)

	require.Equal(t, "FAILED_PRECONDITION", errCode(t, errs))
}

func TestGraphQLStartRun(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	repo := &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunPending}, steps: []stepRow{read}}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `mutation { startRun(id: "run-1") { status } }`)

	require.Empty(t, errs)
	require.Equal(t, "running", data["startRun"].(map[string]any)["status"])
}

func TestGraphQLStartRunNotFound(t *testing.T) {
	h := newGraphQL(&Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}, testWorkflows)

	_, errs := gqlDo(t, h, `mutation { startRun(id: "nope") { status } }`)

	require.Equal(t, "NOT_FOUND", errCode(t, errs))
}

func TestGraphQLCancelRun(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}
	repo := &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `mutation { cancelRun(id: "run-1") { status steps { status } } }`)

	require.Empty(t, errs)
	run := data["cancelRun"].(map[string]any)
	require.Equal(t, "cancelled", run["status"])
	require.Equal(t, "cancelled", run["steps"].([]any)[0].(map[string]any)["status"])
}

func TestGraphQLCancelRunNotFound(t *testing.T) {
	h := newGraphQL(&Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}, testWorkflows)

	_, errs := gqlDo(t, h, `mutation { cancelRun(id: "nope") { status } }`)

	require.Equal(t, "NOT_FOUND", errCode(t, errs))
}

func TestGraphQLTimeline(t *testing.T) {
	created := testTime
	started := testTime.Add(time.Second)
	finished := testTime.Add(4 * time.Second)
	readStart := testTime.Add(time.Second)
	readEnd := testTime.Add(3 * time.Second)
	repo := &graphqlRepo{&fakeRepo{
		run: runRow{ID: "run-1", Status: RunCompleted, CreatedAt: created, StartedAt: &started, FinishedAt: &finished},
		steps: []stepRow{{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{},
			Status: StepCompleted, StartedAt: &readStart, FinishedAt: &readEnd}},
	}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `{ timeline(runId: "run-1") { runId totalDurationMs steps { name startOffsetMs endOffsetMs } } }`)

	require.Empty(t, errs)
	tl := data["timeline"].(map[string]any)
	require.Equal(t, "run-1", tl["runId"])
	require.Equal(t, float64(3000), tl["totalDurationMs"])
	step := tl["steps"].([]any)[0].(map[string]any)
	require.Equal(t, float64(0), step["startOffsetMs"])
	require.Equal(t, float64(2000), step["endOffsetMs"])
}

func TestGraphQLInternalErrorHidesDetail(t *testing.T) {
	repo := &failingRepo{&fakeRepo{}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	_, errs := gqlDo(t, h, `{ run(id: "run-1") { id } }`)

	require.Equal(t, "INTERNAL", errCode(t, errs))
	require.Equal(t, "internal error", errs[0]["message"])
}

func TestGraphQLBrokenWorkflowsFile(t *testing.T) {
	broken := filepath.Join(t.TempDir(), "workflows.yaml")
	require.NoError(t, os.WriteFile(broken, []byte("workflows: [unclosed"), 0o600))
	h := newGraphQL(&Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}, broken)

	_, errs := gqlDo(t, h, `{ workflows { name } }`)

	require.Equal(t, "INTERNAL", errCode(t, errs))
	require.NotEmpty(t, errs[0]["message"])
}

func TestGraphQLRunUpdatedAt(t *testing.T) {
	updated := testTime.Add(5 * time.Second)
	repo := &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunRunning, CreatedAt: testTime, UpdatedAt: updated}}}
	h := newGraphQL(&Executor{repo: repo, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `{ run(id: "run-1") { updatedAt } }`)

	require.Empty(t, errs)
	require.Equal(t, updated.Format(time.RFC3339Nano), data["run"].(map[string]any)["updatedAt"])
}

func TestGraphQLIntrospection(t *testing.T) {
	h := newGraphQL(&Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}, testWorkflows)

	data, errs := gqlDo(t, h, `{ __schema { queryType { name } mutationType { name } } }`)

	require.Empty(t, errs)
	schema := data["__schema"].(map[string]any)
	require.Equal(t, "Query", schema["queryType"].(map[string]any)["name"])
	require.Equal(t, "Mutation", schema["mutationType"].(map[string]any)["name"])
}

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The HTTP routes and the GraphQL operations must return the same data for the
// same run. Each test sends one request to each and compares the results field
// by field, since the two use different key names (snake_case and camelCase).

func newAPIHandler(ex *Executor) http.Handler {
	return (&API{executor: ex, workflowsPath: testWorkflows}).Routes()
}

// httpDo sends one request to an HTTP route and decodes its JSON body.
func httpDo(t *testing.T, h http.Handler, method, path, body string) (int, any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out any
	if rec.Body.Len() > 0 {
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	}
	return rec.Code, out
}

func parityRun(now time.Time) (runRow, []stepRow) {
	started := now.Add(time.Second)
	finished := now.Add(4 * time.Second)
	readStart := now.Add(time.Second)
	readEnd := now.Add(3 * time.Second)
	prepStart := now.Add(3 * time.Second)
	prepEnd := now.Add(4 * time.Second)
	dataRef := "s3://lab-data/runs/run-1/steps/read/run-1-read"
	return runRow{ID: "run-1", WorkflowName: "PCR Amplification", Status: RunCompleted,
			CreatedAt: now, StartedAt: &started, FinishedAt: &finished},
		[]stepRow{
			{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepCompleted,
				StartedAt: &readStart, FinishedAt: &readEnd, DataRef: &dataRef},
			{Name: "combine", DeviceID: "liquid-handler-1", DependsOn: []string{"read"}, Status: StepCompleted,
				StartedAt: &prepStart, FinishedAt: &prepEnd},
		}
}

func TestParityRun(t *testing.T) {
	run, steps := parityRun(testTime)
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{run: run, steps: steps}}, pub: newPublisher()}

	code, httpBody := httpDo(t, newAPIHandler(ex), http.MethodGet, "/runs/run-1", "")
	require.Equal(t, http.StatusOK, code)
	data, errs := gqlDo(t, newGraphQL(ex, testWorkflows), `{ run(id: "run-1") { id status steps { name status dataRef } } }`)
	require.Empty(t, errs)

	h := httpBody.(map[string]any)
	g := data["run"].(map[string]any)
	require.Equal(t, h["id"], g["id"])
	require.Equal(t, h["status"], g["status"])
	hs, gs := h["steps"].([]any), g["steps"].([]any)
	require.Len(t, gs, len(hs))
	for i := range hs {
		hStep, gStep := hs[i].(map[string]any), gs[i].(map[string]any)
		require.Equal(t, hStep["name"], gStep["name"])
		require.Equal(t, hStep["status"], gStep["status"])
		require.Equal(t, hStep["data_ref"], gStep["dataRef"])
	}
}

func TestParityRunsList(t *testing.T) {
	run, steps := parityRun(testTime)
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{run: run, steps: steps}}, pub: newPublisher()}

	code, httpBody := httpDo(t, newAPIHandler(ex), http.MethodGet, "/runs", "")
	require.Equal(t, http.StatusOK, code)
	data, errs := gqlDo(t, newGraphQL(ex, testWorkflows), `{ runs { id status } }`)
	require.Empty(t, errs)

	hs, gs := httpBody.([]any), data["runs"].([]any)
	require.Len(t, gs, len(hs))
	for i := range hs {
		require.Equal(t, hs[i].(map[string]any)["id"], gs[i].(map[string]any)["id"])
		require.Equal(t, hs[i].(map[string]any)["status"], gs[i].(map[string]any)["status"])
	}
}

func TestParityTimeline(t *testing.T) {
	run, steps := parityRun(testTime)
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{run: run, steps: steps}}, pub: newPublisher()}

	code, httpBody := httpDo(t, newAPIHandler(ex), http.MethodGet, "/runs/run-1/timeline", "")
	require.Equal(t, http.StatusOK, code)
	data, errs := gqlDo(t, newGraphQL(ex, testWorkflows),
		`{ timeline(runId: "run-1") { runId status totalDurationMs steps { name startOffsetMs endOffsetMs } } }`)
	require.Empty(t, errs)

	h := httpBody.(map[string]any)
	g := data["timeline"].(map[string]any)
	require.Equal(t, h["run_id"], g["runId"])
	require.Equal(t, h["status"], g["status"])
	require.Equal(t, h["total_duration_ms"], g["totalDurationMs"])
	hs, gs := h["steps"].([]any), g["steps"].([]any)
	require.Len(t, gs, len(hs))
	for i := range hs {
		hStep, gStep := hs[i].(map[string]any), gs[i].(map[string]any)
		require.Equal(t, hStep["name"], gStep["name"])
		require.Equal(t, hStep["start_offset_ms"], gStep["startOffsetMs"])
		require.Equal(t, hStep["end_offset_ms"], gStep["endOffsetMs"])
	}
}

func TestParityWorkflows(t *testing.T) {
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}

	code, httpBody := httpDo(t, newAPIHandler(ex), http.MethodGet, "/workflows", "")
	require.Equal(t, http.StatusOK, code)
	data, errs := gqlDo(t, newGraphQL(ex, testWorkflows), `{ workflows { name isDefault steps } }`)
	require.Empty(t, errs)

	hs, gs := httpBody.([]any), data["workflows"].([]any)
	require.Len(t, gs, len(hs))
	for i := range hs {
		h, g := hs[i].(map[string]any), gs[i].(map[string]any)
		require.Equal(t, h["name"], g["name"])
		require.Equal(t, h["is_default"], g["isDefault"])
		require.Equal(t, h["steps"], g["steps"])
	}
}

func TestParityCreateRunDefault(t *testing.T) {
	httpEx := &Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}
	gqlEx := &Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}

	code, httpBody := httpDo(t, newAPIHandler(httpEx), http.MethodPost, "/runs", "")
	require.Equal(t, http.StatusCreated, code)
	data, errs := gqlDo(t, newGraphQL(gqlEx, testWorkflows), `mutation { createRun { workflowName status steps { name } } }`)
	require.Empty(t, errs)

	h, g := httpBody.(map[string]any), data["createRun"].(map[string]any)
	require.Equal(t, h["workflow_name"], g["workflowName"])
	require.Equal(t, h["status"], g["status"])
	require.Len(t, g["steps"], len(h["steps"].([]any)))
}

func TestParityUnknownWorkflow(t *testing.T) {
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}

	code, _ := httpDo(t, newAPIHandler(ex), http.MethodPost, "/runs", `{"workflow_name":"nope"}`)
	require.Equal(t, http.StatusBadRequest, code)
	_, errs := gqlDo(t, newGraphQL(ex, testWorkflows), `mutation { createRun(workflowName: "nope") { id } }`)
	require.Equal(t, "BAD_REQUEST", errCode(t, errs))
}

func TestParityNotFound(t *testing.T) {
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{}}, pub: newPublisher()}
	api, gql := newAPIHandler(ex), newGraphQL(ex, testWorkflows)

	code, _ := httpDo(t, api, http.MethodGet, "/runs/nope", "")
	require.Equal(t, http.StatusNotFound, code)
	_, errs := gqlDo(t, gql, `{ run(id: "nope") { id } }`)
	require.Equal(t, "NOT_FOUND", errCode(t, errs))

	code, _ = httpDo(t, api, http.MethodPost, "/runs/nope/start", "")
	require.Equal(t, http.StatusNotFound, code)
	_, errs = gqlDo(t, gql, `mutation { startRun(id: "nope") { id } }`)
	require.Equal(t, "NOT_FOUND", errCode(t, errs))

	code, _ = httpDo(t, api, http.MethodPost, "/runs/nope/cancel", "")
	require.Equal(t, http.StatusNotFound, code)
	_, errs = gqlDo(t, gql, `mutation { cancelRun(id: "nope") { id } }`)
	require.Equal(t, "NOT_FOUND", errCode(t, errs))
}

func TestParityStart(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	newEx := func() *Executor {
		return &Executor{repo: &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunPending}, steps: []stepRow{read}}}, pub: newPublisher()}
	}
	httpEx, gqlEx := newEx(), newEx()

	code, httpBody := httpDo(t, newAPIHandler(httpEx), http.MethodPost, "/runs/run-1/start", "")
	require.Equal(t, http.StatusOK, code)
	data, errs := gqlDo(t, newGraphQL(gqlEx, testWorkflows), `mutation { startRun(id: "run-1") { status steps { status } } }`)
	require.Empty(t, errs)

	h, g := httpBody.(map[string]any), data["startRun"].(map[string]any)
	require.Equal(t, h["status"], g["status"])
	require.Equal(t, h["steps"].([]any)[0].(map[string]any)["status"], g["steps"].([]any)[0].(map[string]any)["status"])
}

func TestParityCancel(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}
	newEx := func() *Executor {
		return &Executor{repo: &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}}, pub: newPublisher()}
	}
	httpEx, gqlEx := newEx(), newEx()

	code, httpBody := httpDo(t, newAPIHandler(httpEx), http.MethodPost, "/runs/run-1/cancel", "")
	require.Equal(t, http.StatusOK, code)
	data, errs := gqlDo(t, newGraphQL(gqlEx, testWorkflows), `mutation { cancelRun(id: "run-1") { status steps { status } } }`)
	require.Empty(t, errs)

	h, g := httpBody.(map[string]any), data["cancelRun"].(map[string]any)
	require.Equal(t, h["status"], g["status"])
	require.Equal(t, h["steps"].([]any)[0].(map[string]any)["status"], g["steps"].([]any)[0].(map[string]any)["status"])
}

func TestParityStartBeforeStart(t *testing.T) {
	ex := &Executor{repo: &graphqlRepo{&fakeRepo{run: runRow{ID: "run-1", Status: RunPending}}}}

	code, _ := httpDo(t, newAPIHandler(ex), http.MethodPost, "/runs/run-1/start", "")
	require.Equal(t, http.StatusInternalServerError, code, "HTTP reports errNotStarted as 500")
	_, errs := gqlDo(t, newGraphQL(ex, testWorkflows), `mutation { startRun(id: "run-1") { id } }`)
	require.Equal(t, "FAILED_PRECONDITION", errCode(t, errs))
}

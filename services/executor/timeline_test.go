package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTimelineShape(t *testing.T) {
	origin := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	started := origin.Add(time.Second)
	finished := origin.Add(3 * time.Second)
	repo := &fakeRepo{
		run: runRow{ID: "run-1", Status: RunCompleted, CreatedAt: origin, StartedAt: &origin, FinishedAt: &finished},
		steps: []stepRow{
			{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepCompleted, StartedAt: &started, FinishedAt: &finished},
		},
	}
	api := &API{executor: &Executor{repo: repo}}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/runs/run-1/timeline", nil)
	api.Routes().ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, map[string]any{
		"run_id":            "run-1",
		"status":            "completed",
		"total_duration_ms": float64(3000),
		"steps": []any{map[string]any{
			"name":            "read",
			"device_id":       "plate-reader-1",
			"status":          "completed",
			"depends_on":      []any{},
			"start_offset_ms": float64(1000),
			"end_offset_ms":   float64(3000),
			"error":           nil,
			"data_ref":        nil,
		}},
	}, body)
}

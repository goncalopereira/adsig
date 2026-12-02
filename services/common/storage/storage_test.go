package storage

import "testing"

func TestDataKey(t *testing.T) {
	cases := []struct {
		name                   string
		runID, stepName, jobID string
		want                   string
	}{
		{name: "plate read", runID: "run-1", stepName: "read", jobID: "run-1-read",
			want: "runs/run-1/steps/read/run-1-read"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DataKey(tc.runID, tc.stepName, tc.jobID); got != tc.want {
				t.Fatalf("DataKey() = %q, want %q", got, tc.want)
			}
		})
	}
}

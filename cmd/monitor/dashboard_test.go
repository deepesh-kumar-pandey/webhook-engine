package monitor

import (
	"errors"
	"strings"
	"testing"
	"time"
)

type failingWriter struct{}

func (f failingWriter) Write(p []byte) (int, error) {
	return 0, errors.New("write failure")
}

func TestRenderDashboard(t *testing.T) {
	testCases := []struct {
		name      string
		stats     *Stats
		jobs      []RecentJob
		err       error
		wantTexts []string
	}{
		{
			name: "successful rendering",
			stats: &Stats{
				Total:         10,
				Pending:       2,
				Processing:    3,
				Succeeded:     4,
				DeadLetter:    1,
				TotalAttempts: 15,
			},
			jobs: []RecentJob{
				{
					ID:       "job-123",
					Status:   "succeeded",
					Attempts: 2,
				},
			},
			wantTexts: []string{
				"WEBHOOK ENGINE MONITOR",
				"Status: RUNNING",
				"Total Jobs:       10",
				"Pending:          2",
				"Processing:       3",
				"Succeeded:        4",
				"Dead Letter:      1",
				"Total Attempts:   15",
				"job-123",
				"succeeded",
				"Press Q to quit | Press R to refresh",
			},
		},
		{
			name: "nil statistics",
			jobs: []RecentJob{},
			wantTexts: []string{
				"Statistics unavailable",
				"No recent jobs available",
			},
		},
		{
			name: "error rendering",
			stats: &Stats{
				Total: 5,
			},
			err: errors.New("database unavailable"),
			wantTexts: []string{
				"Status: ERROR - database unavailable",
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var output strings.Builder

			err := RenderDashboard(
				&output,
				testCase.stats,
				testCase.jobs,
				time.Date(2026, 12, 1, 15, 0, 0, 0, time.Local),
				testCase.err,
			)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			result := output.String()

			for _, want := range testCase.wantTexts {
				if !strings.Contains(result, want) {
					t.Errorf("expected output to contain %q", want)
				}
			}
		})
	}
}

func TestRenderDashboardNilWriter(t *testing.T) {
	err := RenderDashboard(
		nil,
		&Stats{},
		nil,
		time.Now(),
		nil,
	)

	if err == nil {
		t.Fatal("expected nil writer error")
	}
}

func TestRenderDashboardWriteError(t *testing.T) {
	err := RenderDashboard(
		failingWriter{},
		&Stats{},
		nil,
		time.Now(),
		nil,
	)

	if err == nil {
		t.Fatal("expected writer error")
	}
}

func TestTruncate(t *testing.T) {
	testCases := []struct {
		name      string
		value     string
		maxLength int
		expected  string
	}{
		{
			name:      "short value",
			value:     "job-123",
			maxLength: 24,
			expected:  "job-123",
		},
		{
			name:      "exact length",
			value:     "1234567890",
			maxLength: 10,
			expected:  "1234567890",
		},
		{
			name:      "long value",
			value:     "job-12345678901234567890",
			maxLength: 10,
			expected:  "job-123...",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			result := truncate(testCase.value, testCase.maxLength)

			if result != testCase.expected {
				t.Fatalf(
					"expected %q, got %q",
					testCase.expected,
					result,
				)
			}
		})
	}
}

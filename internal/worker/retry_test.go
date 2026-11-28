package worker

import (
	"testing"
	"time"
)

func TestCalculateRetryDelay(t *testing.T) {
	testCases := []struct {
		name          string
		attempt       int
		expectedLimit time.Duration
	}{
		{
			name:          "negative attempt",
			attempt:       -1,
			expectedLimit: 0,
		},
		{
			name:          "zero attempt",
			attempt:       0,
			expectedLimit: 0,
		},
		{
			name:          "first attempt",
			attempt:       1,
			expectedLimit: 2 * time.Second,
		},
		{
			name:          "second attempt",
			attempt:       2,
			expectedLimit: 4 * time.Second,
		},
		{
			name:          "third attempt",
			attempt:       3,
			expectedLimit: 8 * time.Second,
		},
		{
			name:          "eighth attempt",
			attempt:       8,
			expectedLimit: 256 * time.Second,
		},
		{
			name:          "maximum delay",
			attempt:       9,
			expectedLimit: 5 * time.Minute,
		},
		{
			name:          "delay remains capped",
			attempt:       15,
			expectedLimit: 5 * time.Minute,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			delay := calculateRetryDelay(testCase.attempt)

			if delay < 0 || delay > testCase.expectedLimit {
				t.Fatalf(
					"expected delay between 0 and %v, got %v",
					testCase.expectedLimit,
					delay,
				)
			}
		})
	}
}

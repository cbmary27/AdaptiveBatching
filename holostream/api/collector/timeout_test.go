package collector

import (
	"testing"
	"time"
)

// Team 8: Added unit tests for remainingTimeout and validatePendingBatchTimeout
func TestRemainingTimeout(t *testing.T) {

	first := time.Unix(1000, 0)

	tests := []struct {
		name    string
		now     time.Time
		timeout time.Duration
		want    time.Duration
	}{
		{"just started", first, 200 * time.Millisecond, 200 * time.Millisecond},
		{"half way", first.Add(100 * time.Millisecond), 200 * time.Millisecond, 100 * time.Millisecond},
		{"exactly due", first.Add(200 * time.Millisecond), 200 * time.Millisecond, 0},
		{"overdue", first.Add(500 * time.Millisecond), 200 * time.Millisecond, -300 * time.Millisecond},
		// A timeout shrink applies to an already pending batch: 10s -> 1s
		// when the batch is already 5s old means it is overdue right away
		{"shrunk below age", first.Add(5 * time.Second), time.Second, -4 * time.Second},
		// A timeout increase gives the pending batch more time
		{"grown", first.Add(5 * time.Second), 10 * time.Second, 5 * time.Second},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := remainingTimeout(first, tc.now, tc.timeout)
			if got != tc.want {
				t.Errorf("remainingTimeout = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestValidatePendingBatchTimeout(t *testing.T) {

	const ms = time.Millisecond

	tests := []struct {
		name     string
		d        time.Duration
		min, max time.Duration
		wantErr  bool
	}{
		{"zero rejected", 0, 0, 0, true},
		{"negative rejected", -ms, 0, 0, true},
		{"no bounds configured", 50 * ms, 0, 0, false},
		{"inside bounds", 50 * ms, 10 * ms, 100 * ms, false},
		{"at min", 10 * ms, 10 * ms, 100 * ms, false},
		{"at max", 100 * ms, 10 * ms, 100 * ms, false},
		{"below min", 5 * ms, 10 * ms, 100 * ms, true},
		{"above max", 150 * ms, 10 * ms, 100 * ms, true},
		{"only min set, above", time.Hour, 10 * ms, 0, false},
		{"only max set, below", ms, 0, 100 * ms, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validatePendingBatchTimeout(tc.d, tc.min, tc.max)
			if (err != nil) != tc.wantErr {
				t.Errorf("err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

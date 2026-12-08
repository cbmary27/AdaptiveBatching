package controller

import (
	"testing"
	"time"
)

type fakeCollector struct {
	timeout time.Duration
}

func (f *fakeCollector) SetPendingBatchTimeout(d time.Duration) error {
	f.timeout = d
	return nil
}

func TestTimeoutControllerUpdate(t *testing.T) {
	tests := []struct {
		name     string
		rate     float64
		expected  time.Duration
	}{
		{
			name:    "normal rate",
			rate:    100,
			expected: 400 * time.Millisecond,
		},
		{
			name:    "low rate",
			rate:    20,
			expected: 2 * time.Second,
		},
		{
			name:    "high rate",
			rate:    1000,
			expected: 100 * time.Millisecond,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fc := &fakeCollector{}

			tc, err := NewTimeoutController(
				fc,
				50,
				100*time.Millisecond,
				2*time.Second,
			)
			if err != nil {
				t.Fatal(err)
			}

			timeout, err := tc.Update(tt.rate)
			if err != nil {
				t.Fatal(err)
			}

			if timeout != tt.expected {
				t.Errorf("Expected %v, got %v", tt.expected, timeout)
			}

			if fc.timeout != tt.expected {
				t.Errorf("Collector timeout expected %v, got %v",
					tt.expected, fc.timeout)
			}
		})
	}
}

func TestTimeoutControllerInvalidRate(t *testing.T) {
	fc := &fakeCollector{}

	tc, err := NewTimeoutController(
		fc,
		50,
		100*time.Millisecond,
		2*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}

	invalidRates := []float64{0, -10}

	for _, rate := range invalidRates {
		if _, err := tc.Update(rate); err == nil {
			t.Errorf("Expected error for input rate %v", rate)
		}
	}
}

func TestTimeoutControllerClamps(t *testing.T) {
	fc := &fakeCollector{}

	tc, err := NewTimeoutController(
		fc,
		50,
		100*time.Millisecond,
		2*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Extremely high rate should clamp to minimum.
	timeout, err := tc.Update(100000)
	if err != nil {
		t.Fatal(err)
	}
	if timeout != 100*time.Millisecond {
		t.Errorf("Expected minimum timeout, got %v", timeout)
	}

	// Extremely low rate should clamp to maximum.
	timeout, err = tc.Update(1)
	if err != nil {
		t.Fatal(err)
	}
	if timeout != 2*time.Second {
		t.Errorf("Expected maximum timeout, got %v", timeout)
	}
}

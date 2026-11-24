package worker

import (
	"sync"
	"testing"
	"time"
)

func TestParseBatchSchedule(t *testing.T) {
	steps, err := parseBatchSchedule("0:8192, 140:32768,220.5:131072")
	if err != nil {
		t.Fatal(err)
	}
	want := []batchScheduleStep{
		{0, 8192},
		{140 * time.Second, 32768},
		{220500 * time.Millisecond, 131072},
	}
	if len(steps) != len(want) {
		t.Fatalf("got %d steps, want %d", len(steps), len(want))
	}
	for i := range want {
		if steps[i] != want[i] {
			t.Errorf("step %d: got %+v, want %+v", i, steps[i], want[i])
		}
	}

	for _, bad := range []string{"", "8192", "a:1", "1:a", "1:0", "-1:10", "10:1,5:2"} {
		if _, err := parseBatchSchedule(bad); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}

type fakeSizer struct {
	mu    sync.Mutex
	sizes []int64
}

func (f *fakeSizer) GetBatchSize() int64 { return 0 }
func (f *fakeSizer) SetBatchSize(b int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sizes = append(f.sizes, b)
	return nil
}

func TestRunBatchSchedule(t *testing.T) {
	f := &fakeSizer{}
	steps := []batchScheduleStep{{0, 1}, {20 * time.Millisecond, 2}, {40 * time.Millisecond, 3}}
	begin := time.Now()
	runBatchSchedule(f, steps, begin, "test")
	if took := time.Since(begin); took < 40*time.Millisecond {
		t.Errorf("schedule finished after %v, before its last step", took)
	}
	if len(f.sizes) != 3 || f.sizes[0] != 1 || f.sizes[1] != 2 || f.sizes[2] != 3 {
		t.Errorf("sizes set: %v", f.sizes)
	}
}

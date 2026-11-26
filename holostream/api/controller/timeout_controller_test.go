package controller

import (
    "context"
    "testing"
    "time"
)

type fakeCollector struct {
    timeout chan time.Duration
}

func (f *fakeCollector) SetPendingBatchTimeout(d time.Duration) error {
    f.timeout <- d
    return nil
}

func TestTimeoutController(t *testing.T) {
    fake := &fakeCollector{
        timeout: make(chan time.Duration, 2),
    }

    tc := NewTimeoutController(fake, 300*time.Millisecond)

    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    metrics := make(chan float64, 2)

    go tc.Run(ctx, metrics)
    metrics <- 30

    if got := <-fake.timeout; got != 350*time.Millisecond {
        t.Fatalf("expected 350ms, got %v", got)
    }
    metrics <- 70

    if got := <-fake.timeout; got != 300*time.Millisecond {
        t.Fatalf("expected 300ms, got %v", got)
    }
}
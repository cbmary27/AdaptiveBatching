
package controller

import (
    "context"
    "log"
    "time"
)
type TimeoutAdjustable interface {
	SetPendingBatchTimeout(time.Duration) error
}

type TimeoutController struct {
	collector      TimeoutAdjustable
	currentTimeout time.Duration
}

func NewTimeoutController(
	c TimeoutAdjustable,
	initialTimeout time.Duration,
) *TimeoutController {
	return &TimeoutController{
		 collector:      c,
		 currentTimeout: initialTimeout,
	}
}

func (tc *TimeoutController) Run(ctx context.Context, metrics <-chan float64) {
    for {
        select {
        case value := <-metrics:
            const threshold = 50.0
            const step = 50 * time.Millisecond

            newTimeout := tc.currentTimeout

            if value < threshold {
                newTimeout += step
            } else {
                newTimeout -= step
            }

            if newTimeout < 100*time.Millisecond {
                newTimeout = 100 * time.Millisecond
            }

            if newTimeout > time.Second {
                newTimeout = time.Second
            }

            if err := tc.collector.SetPendingBatchTimeout(newTimeout); err != nil {
                log.Printf("[Controller] Timeout update failed: %v", err)
                continue
            }

            tc.currentTimeout = newTimeout

            log.Printf(
                "[Controller] Received metric: %.2f%% | Timeout: %v",
                value,
                newTimeout,
            )

        case <-ctx.Done():
            return
        }
    }
}

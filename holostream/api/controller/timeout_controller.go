package controller

// Team 8: A timeout controller that calculates a pending batch flush timeout
// based on the incoming record rate and target batch size
// applies min/max limits, and dynamically updates the collector’s timeout

import (
	"context"
	"fmt"
	"log"
	"math"
	"time"
)

type TimeoutAdjustable interface {
	SetPendingBatchTimeout(time.Duration) error
}

type TimeoutController struct {
	collector          TimeoutAdjustable
	targetBatchRecords float64
	minTimeout         time.Duration
	maxTimeout         time.Duration
}

const safetyFactor = 0.8

func NewTimeoutController(
	collector TimeoutAdjustable,
	targetBatchRecords float64,
	minTimeout time.Duration,
	maxTimeout time.Duration,
) (*TimeoutController, error) {
	if collector == nil {
		return nil, fmt.Errorf("Collector cannot be nil")
	}
	if targetBatchRecords <= 0 {
		return nil, fmt.Errorf("Target batch size must be positive")
	}
	if minTimeout <= 0 || maxTimeout < minTimeout {
		return nil, fmt.Errorf("Invalid timeout bounds")
	}

	return &TimeoutController{
		collector:          collector,
		targetBatchRecords: targetBatchRecords,
		minTimeout:         minTimeout,
		maxTimeout:         maxTimeout,
	}, nil
}

// Run continuously receives input-rate metrics and adjusts the timeout.
func (tc *TimeoutController) Run(ctx context.Context, metrics <-chan float64) {
	for {
		select {
		case <-ctx.Done():
			return

		case inputRate, ok := <-metrics:
			if !ok {
				return
			}

			timeout, err := tc.Update(inputRate)
			if err != nil {
				log.Printf("[TimeoutController] Failed to update timeout: %v", err)
				continue
			}

			log.Printf("[TimeoutController] Input rate: %.2f records/sec, new timeout: %v",
				inputRate, timeout)
		}
	}
}

// Update calculates and applies a new pending batch timeout
// based on the current input rate (records per second).
func (tc *TimeoutController) Update(inputRate float64) (time.Duration, error) {
	if inputRate <= 0 || math.IsNaN(inputRate) || math.IsInf(inputRate, 0) {
		return 0, fmt.Errorf("Input rate must be a finite positive value")
	}

	timeoutSeconds := safetyFactor * tc.targetBatchRecords / inputRate
	timeout := time.Duration(timeoutSeconds * float64(time.Second))

	// Clamp the calculated timeout to configured bounds.
	if timeout < tc.minTimeout {
		timeout = tc.minTimeout
	}
	if timeout > tc.maxTimeout {
		timeout = tc.maxTimeout
	}

	if err := tc.collector.SetPendingBatchTimeout(timeout); err != nil {
		return 0, err
	}

	return timeout, nil
}

package benchkit

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Phase of a producer's workload: a rate (records/s) for a duration
type Phase struct {
	Rate     float64
	Duration time.Duration
}

// ParsePhases reads "rate:duration,rate:duration,...", e.g.
// "20000:60s,80000:30s,10000:60s". A constant load is one phase.
func ParsePhases(s string) ([]Phase, error) {
	var phases []Phase
	for _, part := range strings.Split(s, ",") {
		rateStr, durStr, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("phase %q: want rate:duration", part)
		}
		rate, err := strconv.ParseFloat(rateStr, 64)
		if err != nil || rate <= 0 {
			return nil, fmt.Errorf("phase %q: bad rate", part)
		}
		dur, err := time.ParseDuration(durStr)
		if err != nil || dur <= 0 {
			return nil, fmt.Errorf("phase %q: bad duration", part)
		}
		phases = append(phases, Phase{Rate: rate, Duration: dur})
	}
	if len(phases) == 0 {
		return nil, fmt.Errorf("no phases in %q", s)
	}
	return phases, nil
}

package job

import "math/rand/v2"

// Completion describes the next job state for a validated execution result.
type Completion struct {
	Status    JobStatus
	DelayMS   int64
	Remaining int32
}

func (r ExecutionResult) Retryable() bool {
	if !r.Valid() || r.Failure == "" {
		return false
	}
	// A known rejection (including redirects) takes precedence over a
	// subsequent read failure or interruption while consuming its body.
	if code := r.HTTPStatus; code != 0 && (code < 200 || code >= 300) {
		switch code {
		case 408, 425, 429, 500, 502, 503, 504:
			return true
		default:
			return false
		}
	}
	switch r.Failure {
	case DNS, Connection, ResponseRead, Timeout, Interrupted, LeaseBudget:
		return true
	default:
		return false
	}
}

// Compare before doubling, even at attempt 100.
func (p RetryPolicy) baseDelayMS(attempt int32) int64 {
	b := p.InitialBackoffMS
	for i := int32(1); i < attempt; i++ {
		if b > p.MaxBackoffMS/2 {
			return p.MaxBackoffMS
		}
		b *= 2
	}
	return b
}

func equalJitter(base int64, draw func(int64) int64) int64 {
	low := base - base/2
	return low + draw(base-low+1)
}

// Decide uses the locked policy and count, including the current attempt.
// Package-level math/rand/v2 functions are safe across concurrent workers.
func (p RetryPolicy) Decide(attempt int32, r ExecutionResult) Completion {
	d := Completion{Status: DeadLetter, Remaining: p.MaxAttempts - attempt}
	if r.Failure == "" && r.Valid() {
		d.Status = Succeeded
	} else if d.Remaining > 0 && r.Retryable() {
		d.Status = RetryWait
		d.DelayMS = equalJitter(p.baseDelayMS(attempt), rand.Int64N)
	}
	return d
}

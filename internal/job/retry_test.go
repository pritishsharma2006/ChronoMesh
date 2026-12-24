package job

import (
	"sync"
	"testing"
)

func TestRetryClassification(t *testing.T) {
	for code := 100; code <= 599; code++ {
		want := code == 408 || code == 425 || code == 429 || code == 500 || code == 502 || code == 503 || code == 504
		if (ExecutionResult{Failure: HTTPStatus, HTTPStatus: code}).Retryable() != want {
			t.Fatal(code)
		}
	}
	for _, tc := range []struct {
		failure Failure
		code    int
		want    bool
	}{
		{InvalidTask, 0, false}, {NetworkPolicy, 0, false}, {TLS, 0, false}, {DNS, 0, true}, {Connection, 0, true},
		{ResponseRead, 0, true}, {ResponseRead, 200, true}, {ResponseRead, 302, false}, {Timeout, 400, false}, {Interrupted, 503, true},
		{Timeout, 0, true}, {Interrupted, 0, true}, {LeaseBudget, 0, true},
		{"ownership_lost", 0, false}, {"unknown", 0, false}, {HTTPStatus, 0, false}, {DNS, 503, false}, {"", 503, false}, {"", 204, false},
	} {
		r := ExecutionResult{Failure: tc.failure, HTTPStatus: tc.code}
		if r.Retryable() != tc.want {
			t.Fatal(tc)
		}
	}
}

func TestRetryDelay(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 100, InitialBackoffMS: 3, MaxBackoffMS: 23}
	for i, want := range []int64{3, 6, 12, 23, 23} {
		if got := p.baseDelayMS(int32(i + 1)); got != want {
			t.Fatal(i, got)
		}
	}
	for _, b := range []int64{1, 2, 3, 101, 86400000} {
		if equalJitter(b, func(int64) int64 { return 0 }) != (b+1)/2 || equalJitter(b, func(n int64) int64 { return n - 1 }) != b {
			t.Fatal(b)
		}
		p.InitialBackoffMS, p.MaxBackoffMS = b, b
		if p.baseDelayMS(100) != b {
			t.Fatal("equal cap")
		}
	}
	p.InitialBackoffMS = 1
	want := int64(1)
	for n := int32(1); n <= 100; n++ {
		if p.baseDelayMS(n) != want {
			t.Fatal(n)
		}
		want = min(want*2, p.MaxBackoffMS)
	}
}

func TestRetryDecision(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 100, InitialBackoffMS: 1, MaxBackoffMS: 86400000}
	var wg sync.WaitGroup
	for n := int32(1); n <= 100; n++ {
		wg.Go(func() {
			d := p.Decide(n, ExecutionResult{Failure: Timeout})
			b := p.baseDelayMS(n)
			if n < 100 && (d.Status != RetryWait || d.DelayMS < (b+1)/2 || d.DelayMS > b || d.Remaining != 100-n) {
				t.Error(n, d)
			}
			if n == 100 && d != (Completion{Status: DeadLetter}) {
				t.Error(d)
			}
		})
	}
	wg.Wait()
	p.MaxAttempts = 1
	if p.Decide(1, ExecutionResult{Failure: DNS}).Status != DeadLetter || p.Decide(1, ExecutionResult{HTTPStatus: 200}).Status != Succeeded {
		t.Fatal("final attempt")
	}
}

package postgres

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"
)

func TestClaimValidation(t *testing.T) {
	const lease = 30 * time.Second
	for _, id := range []string{"", " ", " x", "x\u00a0", "x\ny", "a\x00b", "a\u0085b", "\xff", strings.Repeat("é", 64) + "x"} {
		if claims, err := new(Jobs).Claim(t.Context(), id, 1, lease); err != ErrInvalid || claims != nil {
			t.Errorf("accepted worker %q", id)
		}
	}
	for _, limit := range []int{math.MinInt, -1, 0, 101, math.MaxInt} {
		if claims, err := new(Jobs).Claim(t.Context(), "worker", limit, lease); err != ErrInvalid || claims != nil {
			t.Errorf("accepted limit %d", limit)
		}
	}
	for _, d := range []time.Duration{math.MinInt64, -1, 0, time.Millisecond - 1, time.Second + 1, 24*time.Hour + time.Millisecond, math.MaxInt64} {
		if claims, err := new(Jobs).Claim(t.Context(), "worker", 1, d); err != ErrInvalid || claims != nil {
			t.Errorf("accepted lease %s", d)
		}
	}
	if !validClaim(strings.Repeat("é", 64), 100, 24*time.Hour) || !validClaim("worker 1", 1, time.Millisecond) {
		t.Fatal("rejected valid boundary")
	}
}

func TestClaimEmptyAndCancelled(t *testing.T) {
	claims, err := claimLocked(t.Context(), nil, nil, "worker", time.Second)
	if err != nil || claims == nil || len(claims) != 0 {
		t.Fatal("empty selection should succeed without mutations")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if claims, err := new(Jobs).Claim(ctx, "worker", 1, time.Second); err != context.Canceled || claims != nil {
		t.Fatal("expected cancellation before acquiring a connection")
	}
	ctx, stop := context.WithDeadline(t.Context(), time.Time{})
	defer stop()
	if claims, err := new(Jobs).Claim(ctx, "worker", 1, time.Second); err != context.DeadlineExceeded || claims != nil {
		t.Fatal("expected expired deadline before acquiring a connection")
	}
}

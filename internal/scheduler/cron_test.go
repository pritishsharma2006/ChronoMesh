package scheduler

import (
	"strings"
	"testing"
	"time"
)

func TestNext(t *testing.T) {
	for _, tc := range []struct{ expr, after, want string }{
		{"*/5 * * * *", "2026-12-31T23:55:00Z", "2027-01-01T00:00:00Z"},
		{"0 * * * *", "2026-03-01T05:30:01+05:30", "2026-03-01T01:00:00Z"},
		{"0 0 * * *", "2026-04-30T23:59:59.999999Z", "2026-05-01T00:00:00Z"},
		{"0 9 * * 1-5", "2026-12-25T09:00:00Z", "2026-12-28T09:00:00Z"},
		{"0 0 29 2 *", "2024-02-29T00:00:00Z", "2028-02-29T00:00:00Z"},
		{"15,45 12 * JAN MON", "2026-01-05T12:15:00Z", "2026-01-05T12:45:00Z"},
	} {
		ref, err := time.Parse(time.RFC3339Nano, tc.after)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 4 {
			next, err := Next(tc.expr, ref)
			if err != nil || !next.After(ref) || next.Location() != time.UTC || (i == 0 && next.Format(time.RFC3339) != tc.want) {
				t.Fatalf("%q after %s: got %s (%v)", tc.expr, ref, next, err)
			}
			ref = next
		}
	}
}

func TestInvalidCron(t *testing.T) {
	for _, expr := range []string{"", "* * * *", "0 0 0 * * *", "TZ=UTC * * * * *", "CRON_TZ=America/New_York 0 0 * * *", "TZ=UTC", "@every 5m", "@daily", "60 * * * *", "0 24 * * *", "*/0 * * * *", "0 0 31 2 *", "1,,2 * * * *", "0 0 * * 7", "* * * ? *", "*-10 * * * *", strings.Repeat(" ", 256) + "* * * * *"} {
		if _, err := Next(expr, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)); err != ErrCron {
			t.Errorf("accepted %q", expr)
		}
	}
}

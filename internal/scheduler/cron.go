// Package scheduler computes UTC occurrences and drives bounded scheduling passes.
package scheduler

import (
	"errors"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

var (
	parser  = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	ErrCron = errors.New("cron_expression must be a valid five-field UTC cron expression of at most 256 bytes with a future occurrence")
)

// Next is exclusive. No schedule can override the UTC reference location.
func Next(expression string, after time.Time) (time.Time, error) {
	if len(expression) > 256 || strings.ContainsAny(expression, "=@?+\r\n") {
		return time.Time{}, ErrCron
	}
	// robfig accepts empty list elements and ignores a range suffix on '*'.
	for _, field := range strings.Fields(expression) {
		if strings.HasPrefix(field, ",") || strings.HasSuffix(field, ",") || strings.Contains(field, ",,") || strings.Contains(field, "*-") {
			return time.Time{}, ErrCron
		}
	}
	spec, err := parser.Parse(expression)
	if err != nil {
		return time.Time{}, ErrCron
	}
	next := spec.Next(after.UTC())
	if next.IsZero() || !next.After(after) || next.Year() > 9999 {
		return time.Time{}, ErrCron
	}
	return next, nil
}

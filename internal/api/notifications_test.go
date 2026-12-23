package api

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type submissionStub struct {
	stub
	status  job.JobStatus
	created bool
}

func (s *submissionStub) Submit(_ context.Context, in postgres.Submission) (job.Job, bool, error) {
	return job.Job{ID: uuid, Task: in.Task, Status: s.status}, s.created, s.err
}

func TestSubmissionNotifications(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      job.JobStatus
		created     bool
		err         error
		body        string
		code, count int
	}{
		{"pending", job.Pending, true, nil, basic, 201, 1},
		{"scheduled", job.Scheduled, true, nil, basic, 201, 0},
		{"cancelled", job.Cancelled, true, nil, basic, 201, 0},
		{"replay", job.Pending, false, nil, basic, 200, 0},
		{"invalid", job.Pending, true, nil, "{}", 400, 0},
		{"rejected", job.Pending, true, postgres.ErrDatabase, basic, 500, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &submissionStub{stub: stub{err: tc.err}, status: tc.status, created: tc.created}
			calls := 0
			h := NewWithPublisher(store, nil, time.Minute, slog.New(slog.DiscardHandler), func(context.Context) { calls++ })
			expect(t, request(h, "POST", base, tc.body), tc.code, "")
			if calls != tc.count {
				t.Fatalf("published %d times", calls)
			}
		})
	}
}

package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func example() CreateJob {
	return CreateJob{Status: job.Pending, Task: job.Task{
		Name: "notify", TargetURL: "https://example.org/task", Method: "POST",
		Payload: []byte(`{"x":1}`), Priority: 7, TimeoutMS: 30000,
		RetryPolicy: job.RetryPolicy{MaxAttempts: 3, InitialBackoffMS: 100, MaxBackoffMS: 5000},
	}}
}

func TestInputs(t *testing.T) {
	r := new(Jobs)
	ctx := t.Context()
	if !example().valid() {
		t.Fatal("valid job rejected")
	}
	blank := " "
	for _, change := range []func(*CreateJob){
		func(j *CreateJob) { j.ID = "bad" },
		func(j *CreateJob) { j.Name = " " },
		func(j *CreateJob) { j.Method = "bad method" },
		func(j *CreateJob) { j.TargetURL = "ftp://example.org" },
		func(j *CreateJob) { j.TargetURL = "http://example.org:65536" },
		func(j *CreateJob) { j.Payload = []byte("{") },
		func(j *CreateJob) { j.MaxAttempts = 0 },
		func(j *CreateJob) { j.InitialBackoffMS = 0 },
		func(j *CreateJob) { j.MaxBackoffMS = 1 },
		func(j *CreateJob) { j.TimeoutMS = 86400001 },
		func(j *CreateJob) { j.ScheduleID = &blank },
		func(j *CreateJob) { j.IdempotencyKey = &blank },
	} {
		in := example()
		change(&in)
		if _, err := r.Create(ctx, in); err != ErrInvalid {
			t.Error("invalid job accepted")
		}
	}
	for _, status := range []job.JobStatus{"invalid", job.Scheduled, job.Running, job.RetryWait, job.Cancelled, job.Succeeded, job.DeadLetter} {
		in := example()
		in.Status = status
		if _, err := r.Create(ctx, in); err != ErrInvalid {
			t.Errorf("invalid initial status or missing time %s", status)
		}
	}
	for _, o := range []ListOptions{{}, {Limit: 101}, {Limit: 1, Offset: -1}, {Limit: 1, Offset: 1000001}, {Limit: 2, Status: "invalid"}} {
		if _, err := r.List(ctx, o); err != ErrInvalid {
			t.Error("invalid page accepted")
		}
	}
	if _, err := r.Get(ctx, "bad"); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := r.Attempts(ctx, "bad", 1, 0); err != ErrInvalid {
		t.Fatal(err)
	}
}

func TestMaxAttempts(t *testing.T) {
	for _, tc := range []struct {
		n     int32
		valid bool
	}{{0, false}, {1, true}, {100, true}, {101, false}} {
		in := example()
		in.MaxAttempts = tc.n
		if in.valid() != tc.valid {
			t.Errorf("max_attempts=%d: want valid=%t", tc.n, tc.valid)
		}
	}
}

// A JSON string includes its two enclosing quotes in the submitted byte count.
func jsonString(size int) []byte {
	return []byte(`"` + strings.Repeat("x", size-2) + `"`)
}

func TestPayloadSize(t *testing.T) {
	in := example()
	for _, size := range []int{1048575, 1048576} {
		in.Payload = jsonString(size)
		if !in.valid() {
			t.Errorf("rejected %d-byte JSON", size)
		}
	}
	in.Payload = jsonString(1048577)
	if _, err := new(Jobs).Create(t.Context(), in); err != ErrInvalid {
		t.Errorf("oversized payload: %v", err)
	}
}

func TestAttemptPageValidation(t *testing.T) {
	const id = "00000000-0000-0000-0000-000000000001"
	for _, tc := range []struct{ limit, offset int }{{-1, 0}, {0, 0}, {101, 0}, {1, -1}, {1, 1000001}} {
		if _, err := new(Jobs).Attempts(t.Context(), id, tc.limit, tc.offset); err != ErrInvalid {
			t.Errorf("limit=%d offset=%d: got %v", tc.limit, tc.offset, err)
		}
	}
}

func TestErrors(t *testing.T) {
	for _, tc := range []struct{ in, want error }{
		{pgx.ErrNoRows, ErrNotFound}, {context.Canceled, context.Canceled}, {context.DeadlineExceeded, context.DeadlineExceeded},
		{&pgconn.PgError{Code: "23505", Detail: "secret"}, ErrConflict}, {&pgconn.PgError{Code: "23514"}, ErrInvalid}, {errors.New("secret"), ErrDatabase},
	} {
		if classify(tc.in) != tc.want {
			t.Errorf("expected %v", tc.want)
		}
	}
	if _, err := Open(t.Context(), "postgres://user:secret@host:invalid/db", 1); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("unsafe configuration error")
	}
}

package api

import (
	"encoding/json"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type submitRequest struct {
	CronExpression   string          `json:"cron_expression"`
	Name             string          `json:"name"`
	TargetURL        string          `json:"target_url"`
	Method           string          `json:"method"`
	Payload          json.RawMessage `json:"payload"`
	Priority         int32           `json:"priority"`
	ScheduledAt      string          `json:"scheduled_at"`
	MaxAttempts      int32           `json:"max_attempts"`
	InitialBackoffMS int64           `json:"initial_backoff_ms"`
	MaxBackoffMS     int64           `json:"max_backoff_ms"`
	TimeoutMS        int64           `json:"timeout_ms"`
}

type summary struct {
	ReplayedFromJobID *string       `json:"replayed_from_job_id,omitempty"`
	ID                string        `json:"id"`
	Name              string        `json:"name"`
	Status            job.JobStatus `json:"status"`
	Priority          int32         `json:"priority"`
	AttemptCount      int32         `json:"attempt_count"`
	MaxAttempts       int32         `json:"max_attempts"`
	ScheduledAt       time.Time     `json:"scheduled_at"`
	CreatedAt         time.Time     `json:"created_at"`
	UpdatedAt         time.Time     `json:"updated_at"`
	CompletedAt       *time.Time    `json:"completed_at"`
}

type jobResponse struct {
	ScheduleID   *string    `json:"schedule_id,omitempty"`
	OccurrenceAt *time.Time `json:"occurrence_at,omitempty"`
	summary
	TargetURL        string          `json:"target_url"`
	Method           string          `json:"method"`
	Payload          json.RawMessage `json:"payload"`
	InitialBackoffMS int64           `json:"initial_backoff_ms"`
	MaxBackoffMS     int64           `json:"max_backoff_ms"`
	TimeoutMS        int64           `json:"timeout_ms"`
	LastError        *string         `json:"last_error"`
}

type attemptResponse struct {
	ID          string            `json:"id"`
	JobID       string            `json:"job_id"`
	Number      int32             `json:"attempt_number"`
	Status      job.AttemptStatus `json:"status"`
	WorkerID    string            `json:"worker_id"`
	StartedAt   time.Time         `json:"started_at"`
	CompletedAt *time.Time        `json:"completed_at"`
	HTTPStatus  *int16            `json:"http_status"`
	Error       *string           `json:"error_details"`
	Response    *string           `json:"response_excerpt"`
}

type pagination struct {
	Limit   int  `json:"limit"`
	Offset  int  `json:"offset"`
	HasMore bool `json:"has_more"`
}
type jobList struct {
	Jobs []summary `json:"jobs"`
	pagination
}
type attemptList struct {
	Attempts []attemptResponse `json:"attempts"`
	pagination
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := t.UTC()
	return &v
}

func brief(j postgres.Summary) summary {
	return summary{ReplayedFromJobID: j.ReplayedFromJobID, ID: j.ID, Name: j.Name, Status: j.Status, Priority: j.Priority, AttemptCount: j.AttemptCount,
		MaxAttempts: j.MaxAttempts, ScheduledAt: j.ScheduledAt.UTC(), CreatedAt: j.CreatedAt.UTC(),
		UpdatedAt: j.UpdatedAt.UTC(), CompletedAt: utc(j.CompletedAt)}
}

func detail(j job.Job) jobResponse {
	return jobResponse{ScheduleID: j.ScheduleID, OccurrenceAt: utc(j.OccurrenceAt),
		summary: brief(postgres.Summary{ReplayedFromJobID: j.ReplayedFromJobID, ID: j.ID, Name: j.Name, Status: j.Status, Priority: j.Priority,
			AttemptCount: j.AttemptCount, MaxAttempts: j.MaxAttempts, ScheduledAt: j.ScheduledAt, CreatedAt: j.CreatedAt, UpdatedAt: j.UpdatedAt, CompletedAt: j.CompletedAt}),
		TargetURL: j.TargetURL, Method: j.Method, Payload: j.Payload, InitialBackoffMS: j.InitialBackoffMS,
		MaxBackoffMS: j.MaxBackoffMS, TimeoutMS: j.TimeoutMS, LastError: j.LastError,
	}
}

func history(a job.JobAttempt) attemptResponse {
	return attemptResponse{ID: a.ID, JobID: a.JobID, Number: a.Number, Status: a.Status, WorkerID: a.WorkerID,
		StartedAt: a.StartedAt.UTC(), CompletedAt: utc(a.CompletedAt), HTTPStatus: a.HTTPStatus, Error: a.Error, Response: a.Response}
}

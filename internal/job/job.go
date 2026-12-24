package job

import (
	"encoding/json"
	"time"
)

type JobStatus string

const (
	Scheduled  JobStatus = "scheduled"
	Pending    JobStatus = "pending"
	Running    JobStatus = "running"
	RetryWait  JobStatus = "retry_wait"
	Succeeded  JobStatus = "succeeded"
	DeadLetter JobStatus = "dead_letter"
	Cancelled  JobStatus = "cancelled"
)

func (s JobStatus) Valid() bool {
	switch s {
	case Scheduled, Pending, Running, RetryWait, Succeeded, DeadLetter, Cancelled:
		return true
	}
	return false
}
func (s JobStatus) Terminal() bool { return s == Succeeded || s == DeadLetter || s == Cancelled }

type AttemptStatus string

const (
	AttemptRunning   AttemptStatus = "running"
	AttemptSucceeded AttemptStatus = "succeeded"
	AttemptFailed    AttemptStatus = "failed"
	AttemptAbandoned AttemptStatus = "abandoned"
)

type RetryPolicy struct {
	MaxAttempts                    int32
	InitialBackoffMS, MaxBackoffMS int64
}

type Task struct {
	Name, TargetURL, Method string
	Payload                 json.RawMessage
	Priority                int32
	RetryPolicy
	TimeoutMS int64
}

type Job struct {
	ID string
	Task
	Status                     JobStatus
	ScheduledAt                time.Time
	AttemptCount               int32
	IdempotencyKey, ScheduleID *string
	ReplayedFromJobID          *string
	OccurrenceAt               *time.Time
	WorkerID, ClaimToken       *string
	LeaseExpiresAt             *time.Time
	LastError                  *string
	CreatedAt, UpdatedAt       time.Time
	CompletedAt                *time.Time
}

type JobAttempt struct {
	ID, JobID            string
	Number               int32
	WorkerID, ClaimToken string
	Status               AttemptStatus
	StartedAt            time.Time
	CompletedAt          *time.Time
	HTTPStatus           *int16
	Error, Response      *string
}

type RecurringSchedule struct {
	ID string
	Task
	CronExpression       string
	Enabled              bool
	NextRunAt            time.Time
	LastRunAt            *time.Time
	CreatedAt, UpdatedAt time.Time
}

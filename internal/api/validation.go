package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

const bodyLimit = 2 << 20

var timestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func submission(w http.ResponseWriter, r *http.Request, timeout time.Duration) (postgres.Submission, *problem) {
	var in postgres.Submission
	if values := r.Header.Values("Idempotency-Key"); len(values) > 0 {
		key := values[0]
		if len(values) != 1 || strings.TrimSpace(key) == "" || len(key) > 256 || !utf8.ValidString(key) || strings.ContainsAny(key, ",") || strings.IndexFunc(key, unicode.IsControl) >= 0 {
			return in, invalid("provide one nonblank Idempotency-Key of at most 256 bytes without commas or controls")
		}
		in.IdempotencyKey = &key
	}
	task, scheduledAt, p := readTask(w, r, timeout, false)
	if p != nil {
		return in, p
	}
	in.Task = task
	if scheduledAt != "" {
		t, err := time.Parse(time.RFC3339Nano, scheduledAt)
		if err != nil || !timestamp.MatchString(scheduledAt) || t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
			return in, invalid("scheduled_at must be an RFC3339 timestamp with timezone")
		}
		t = t.UTC().Truncate(time.Microsecond)
		in.ScheduledAt = &t
	}
	return in, nil
}

// readTask returns the shared task and either scheduled_at or cron_expression.
func readTask(w http.ResponseWriter, r *http.Request, timeout time.Duration, recurring bool) (job.Task, string, *problem) {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if len(r.Header.Values("Content-Type")) != 1 || err != nil || media != "application/json" {
		return job.Task{}, "", &problem{415, "unsupported_media_type", "Content-Type must be application/json"}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, bodyLimit))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return job.Task{}, "", &problem{413, "payload_too_large", "request body exceeds 2 MiB"}
	}
	if err != nil || !utf8.Valid(body) {
		return job.Task{}, "", invalid("expected a UTF-8 JSON body")
	}
	req := submitRequest{Method: "POST", Payload: json.RawMessage("{}"), MaxAttempts: 3,
		InitialBackoffMS: 1000, MaxBackoffMS: 60000, TimeoutMS: timeout.Milliseconds()}
	if err := decode(body, &req, recurring); err != nil {
		return job.Task{}, "", invalid(err.Error())
	}
	task := job.Task{Name: req.Name, TargetURL: req.TargetURL, Method: req.Method, Payload: req.Payload, Priority: req.Priority,
		RetryPolicy: job.RetryPolicy{MaxAttempts: req.MaxAttempts, InitialBackoffMS: req.InitialBackoffMS, MaxBackoffMS: req.MaxBackoffMS}, TimeoutMS: req.TimeoutMS}
	if err := task.Validate(); err != nil {
		return job.Task{}, "", invalid(err.Error())
	}
	if recurring {
		return task, req.CronExpression, nil
	}
	return task, req.ScheduledAt, nil
}

// Consume each exact top-level name once. RawMessage leaves nested values,
// including arbitrary-precision JSON numbers, for PostgreSQL to interpret.
func decode(body []byte, req *submitRequest, recurring bool) error {
	fields := map[string]any{
		"name": &req.Name, "target_url": &req.TargetURL, "method": &req.Method, "payload": &req.Payload,
		"priority": &req.Priority, "max_attempts": &req.MaxAttempts,
		"initial_backoff_ms": &req.InitialBackoffMS, "max_backoff_ms": &req.MaxBackoffMS, "timeout_ms": &req.TimeoutMS,
	}
	if recurring {
		fields["cron_expression"] = &req.CronExpression
	} else {
		fields["scheduled_at"] = &req.ScheduledAt
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return errors.New("expected a JSON object")
	}
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return errors.New("invalid JSON object")
		}
		key, ok := token.(string)
		dest, known := fields[key]
		if !ok || !known {
			return errors.New("unknown or duplicate submission field")
		}
		delete(fields, key)
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return errors.New("malformed JSON value")
		}
		if key == "payload" {
			req.Payload = raw
			continue
		}
		if bytes.Equal(raw, []byte("null")) || json.Unmarshal(raw, dest) != nil {
			return errors.New("invalid value for " + key)
		}
		if key == "scheduled_at" && req.ScheduledAt == "" {
			return errors.New("scheduled_at cannot be empty")
		}
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') {
		return errors.New("incomplete JSON object")
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("expected exactly one JSON object")
	}
	return nil
}

type pageQuery struct {
	postgres.ListOptions
	Enabled *bool
}

func pageOptions(r *http.Request, filter string) (pageQuery, *problem) {
	o := pageQuery{ListOptions: postgres.ListOptions{Limit: 20}}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return o, invalid("invalid query string")
	}
	for key, values := range q {
		if len(values) != 1 {
			return o, invalid("duplicate query parameter")
		}
		v := values[0]
		switch key {
		case "status":
			o.Status = job.JobStatus(v)
			if filter != "status" || !o.Status.Valid() {
				return o, invalid("invalid or unsupported status filter")
			}
		case "enabled":
			if filter != "enabled" || (v != "true" && v != "false") {
				return o, invalid("enabled must be true or false on schedule lists")
			}
			enabled := v == "true"
			o.Enabled = &enabled
		case "limit", "offset":
			n, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return o, invalid("invalid " + key)
			}
			if key == "limit" {
				o.Limit = int(n)
			} else {
				o.Offset = int(n)
			}
		default:
			return o, invalid("unsupported query parameter")
		}
	}
	if !postgres.ValidPage(o.Limit, o.Offset) {
		return o, invalid("limit must be 1–100 and offset 0–1000000")
	}
	return o, nil
}

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

const (
	base  = "/api/v1/jobs"
	uuid  = "00000000-0000-0000-0000-000000000001"
	basic = `{"name":"demo","target_url":"https://example.org/task"}`
)

func with(fields string) string { return basic[:len(basic)-1] + "," + fields + "}" }

type stub struct {
	input postgres.Submission
	err   error
}

func (s *stub) Submit(ctx context.Context, in postgres.Submission) (job.Job, bool, error) {
	if _, ok := ctx.Deadline(); !ok {
		panic("missing deadline")
	}
	s.input = in
	return job.Job{ID: uuid, Task: in.Task, Status: job.Pending}, true, nil
}
func (s *stub) Get(ctx context.Context, id string) (job.Job, error) {
	if ctx.Err() != nil {
		return job.Job{}, ctx.Err()
	}
	return job.Job{ID: id}, s.err
}

func (s *stub) Summaries(_ context.Context, o postgres.ListOptions) ([]postgres.Summary, bool, error) {
	return []postgres.Summary{{ID: uuid, Status: o.Status}}, true, s.err
}
func (s *stub) Attempts(_ context.Context, id string, limit, offset int) (postgres.AttemptPage, error) {
	return postgres.AttemptPage{Attempts: []job.JobAttempt{{JobID: id, Number: int32(offset + 1), ClaimToken: "private"}}}, s.err
}
func (s *stub) Cancel(_ context.Context, id string) (job.Job, error) {
	return job.Job{ID: id, Status: job.Cancelled}, s.err
}

func TestManagementRoutes(t *testing.T) {
	s := new(stub)
	h := New(s, nil, time.Minute, slog.New(slog.DiscardHandler))
	list := read[jobList](t, request(h, "GET", base+"?status=retry_wait&limit=10&offset=2", ""), 200)
	if list.Limit != 10 || list.Offset != 2 || !list.HasMore || len(list.Jobs) != 1 || list.Jobs[0].Status != job.RetryWait {
		t.Fatal("filter or metadata")
	}
	path := base + "/" + uuid
	attempts := read[attemptList](t, request(h, "GET", path+"/attempts?limit=1&offset=4", ""), 200)
	if len(attempts.Attempts) != 1 || attempts.Attempts[0].Number != 5 || attempts.HasMore {
		t.Fatal("wrong history page")
	}
	cancelled := read[jobResponse](t, request(h, "POST", path+"/cancel", ""), 200)
	if cancelled.ID != uuid || cancelled.Status != job.Cancelled {
		t.Fatal("wrong cancellation result")
	}
	s.err = postgres.ErrUnavailable
	expect(t, request(h, "GET", base, ""), 503, "database_unavailable")
	expect(t, request(h, "GET", path+"/attempts", ""), 503, "database_unavailable")
	expect(t, request(h, "POST", path+"/cancel", ""), 503, "database_unavailable")
}

func request(h http.Handler, method, path, body string, keys ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	for _, k := range keys {
		r.Header.Add("Idempotency-Key", k)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func expect(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status || w.Header().Get("Content-Type") != "application/json" || w.Header().Get("X-Request-ID") == "" || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("expected JSON %d, got %d: %.200s", status, w.Code, w.Body.String())
	}
	if code != "" {
		var out struct {
			Error problem `json:"error"`
		}
		if json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Error.Code != code || out.Error.Message == "" || len(out.Error.Message) > 256 {
			t.Fatalf("expected %s, got %.200s", code, w.Body.String())
		}
	}
}

func TestSubmission(t *testing.T) {
	s := new(stub)
	var logs bytes.Buffer
	h := New(s, nil, 12*time.Second, slog.New(slog.NewJSONHandler(&logs, nil)))
	w := request(h, "POST", base, `{"name":"demo","target_url":"https://example.org/?token=secret","payload":{"secret":9007199254740993}}`, "secret-key")
	expect(t, w, 201, "")
	if w.Header().Get("Location") != base+"/"+uuid || !strings.Contains(w.Body.String(), "9007199254740993") {
		t.Fatal("location or precision")
	}
	if strings.Contains(logs.String(), "secret") || !strings.Contains(logs.String(), w.Header().Get("X-Request-ID")) {
		t.Fatal("unsafe or missing log")
	}
	expect(t, request(h, "POST", base, basic), 201, "")
	in := s.input
	if in.TimeoutMS != 12000 || in.Priority != 0 || in.Method != "POST" || in.ScheduledAt != nil || string(in.Payload) != "{}" || in.MaxAttempts != 3 || in.InitialBackoffMS != 1000 || in.MaxBackoffMS != 60000 {
		t.Fatal("wrong defaults")
	}
	for _, m := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"} {
		expect(t, request(h, "POST", base, with(`"method":"`+m+`","payload":null`)), 201, "")
		if string(s.input.Payload) != "null" {
			t.Fatal("lost null payload")
		}
	}
	expect(t, request(h, "POST", base, with(`"scheduled_at":"2035-03-01T05:30:00.123456789+05:30"`)), 201, "")
	if s.input.ScheduledAt.Format(time.RFC3339Nano) != "2035-03-01T00:00:00.123456Z" {
		t.Fatal("time normalization")
	}
	expect(t, request(h, "POST", base, strings.Replace(basic, "demo", strings.Repeat("é", 128), 1), strings.Repeat("a", 256)), 201, "")
}

func TestValidation(t *testing.T) {
	checkInvalid(t, New(nil, nil, time.Minute, slog.New(slog.DiscardHandler)))
}

func checkInvalid(t *testing.T, h http.Handler) {
	invalidBodies := []string{"", "null", "[]", "{", basic + basic, basic + "x", "{}", basic + "\xff",
		with(`"id":"x"`), with(`"status":"running"`), with(`"name":"other"`), with(`"na\u006de":"demo"`), with(`"METHOD":"POST"`),
		with(`"scheduled_at":""`), with(`"scheduled_at":"2030-01-01T00:00:00"`), with(`"scheduled_at":"2030-01-01T00:00:00+24:00"`),
		with(`"max_attempts":101`), with(`"max_attempts":0`), with(`"timeout_ms":0`), with(`"timeout_ms":86400001`),
		with(`"initial_backoff_ms":0`), with(`"max_backoff_ms":0`), with(`"initial_backoff_ms":60001`), with(`"max_backoff_ms":86400001`),
		with(`"priority":2147483648`), with(`"priority":"0"`), with(`"payload":"` + strings.Repeat("x", (1<<20)-1) + `"`),
		strings.Replace(basic, "demo", strings.Repeat("é", 129), 1), strings.Replace(basic, "demo", " ", 1),
	}
	for _, f := range []string{"name", "target_url", "method", "priority", "scheduled_at", "max_attempts", "initial_backoff_ms", "max_backoff_ms", "timeout_ms"} {
		invalidBodies = append(invalidBodies, `{"name":"demo","target_url":"https://example.org","`+f+`":null}`)
	}
	invalidBodies = append(invalidBodies, `{"name":null,"target_url":"http://example.org"}`, `{"name":"demo","target_url":null}`)
	for _, m := range []string{"", "post", "CONNECT", "TRACE", "CUSTOM", "LONGERMETHODVALUE"} {
		invalidBodies = append(invalidBodies, with(`"method":"`+m+`"`))
	}
	for _, u := range []string{"ftp://example.org", "http://u:p@localhost", "http://host:0", "https://host:65536", "http://host:", "https://example.org/#x", "http://bad..host", "http://-invalid", "http://[not-ip]", "http://999.0.0.1", "http://host/%0a", "http://host/\n", "http://host/" + strings.Repeat("a", 4096)} {
		b, _ := json.Marshal(map[string]string{"name": "demo", "target_url": u})
		invalidBodies = append(invalidBodies, string(b))
	}
	for i, body := range invalidBodies {
		w := request(h, "POST", base, body)
		if w.Code != 400 {
			t.Fatalf("invalid case %d: got %d", i, w.Code)
		}
		expect(t, w, 400, "invalid_request")
	}
	for _, keys := range [][]string{{""}, {"  "}, {"a", "b"}, {"a,b"}, {strings.Repeat("a", 257)}} {
		expect(t, request(h, "POST", base, basic, keys...), 400, "invalid_request")
	}
	expect(t, request(h, "POST", base, strings.Repeat(" ", bodyLimit+1)), 413, "payload_too_large")
	for _, media := range []string{"", "text/plain", "application/json; broken"} {
		r := httptest.NewRequest("POST", base, strings.NewReader(basic))
		r.Header.Set("Content-Type", media)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		expect(t, w, 415, "unsupported_media_type")
	}
	for _, q := range []string{"status=bad", "limit=0", "limit=101", "limit=-1", "offset=-1", "offset=1000001", "offset=0&offset=1", "limit=x", "unknown=a", "status=", "limit=%zz"} {
		expect(t, request(h, "GET", base+"?"+q, ""), 400, "invalid_request")
		expect(t, request(h, "GET", base+"/"+uuid+"/attempts?"+q, ""), 400, "invalid_request")
	}
	expect(t, request(h, "GET", base+"/"+uuid+"/attempts?status=pending", ""), 400, "invalid_request")
	for _, suffix := range []string{"", "/cancel", "/attempts"} {
		method := "GET"
		if suffix == "/cancel" {
			method = "POST"
		}
		expect(t, request(h, method, base+"/bad"+suffix, ""), 400, "invalid_request")
	}
}

func TestRoutesAndErrors(t *testing.T) {
	s := new(stub)
	h := New(s, nil, time.Minute, slog.New(slog.DiscardHandler))
	for path, allow := range map[string]string{base: "GET, HEAD, POST", base + "/" + uuid: "GET, HEAD", base + "/" + uuid + "/cancel": "POST", base + "/" + uuid + "/attempts": "GET, HEAD"} {
		w := request(h, "PUT", path, "")
		expect(t, w, 405, "method_not_allowed")
		if w.Header().Get("Allow") != allow {
			t.Error("wrong Allow header")
		}
	}
	expect(t, request(h, "GET", "/api/v1/unknown", ""), 404, "not_found")
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{postgres.ErrNotFound, 404, "not_found"}, {postgres.ErrConflict, 409, "conflict"}, {postgres.ErrIdempotency, 409, "idempotency_conflict"},
		{postgres.ErrInvalid, 400, "invalid_request"}, {postgres.ErrUnavailable, 503, "database_unavailable"},
		{errors.New("password=secret"), 500, "internal_error"}, {context.DeadlineExceeded, 500, "internal_error"},
	} {
		s.err = tc.err
		w := request(h, "GET", base+"/"+uuid, "")
		expect(t, w, tc.status, tc.code)
		if strings.Contains(w.Body.String(), "secret") {
			t.Fatal("unsafe error")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := httptest.NewRequestWithContext(ctx, "GET", base+"/"+uuid, nil)
	w := httptest.NewRecorder()
	s.err = nil
	h.ServeHTTP(w, r)
	expect(t, w, 500, "internal_error")
}

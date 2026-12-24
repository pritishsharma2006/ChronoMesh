package api

import (
	"bytes"
	"context"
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

const deadBase = "/api/v1/dead-letter/jobs"
const childID = "00000000-0000-0000-0000-000000000002"

func (s *stub) DeadLetters(_ context.Context, limit, offset int) ([]postgres.Summary, bool, error) {
	return []postgres.Summary{{ID: uuid, Status: job.DeadLetter}}, true, s.err
}
func (s *stub) DeadLetter(_ context.Context, id string) (job.Job, error) {
	return job.Job{ID: id, Status: job.DeadLetter}, s.err
}
func (s *stub) Replay(ctx context.Context, id, key string) (job.Job, bool, error) {
	return job.Job{ID: childID, ReplayedFromJobID: &id, Status: job.Pending}, true, s.err
}

type replayStub struct {
	stub
	created bool
}

func (s *replayStub) Replay(ctx context.Context, id, key string) (job.Job, bool, error) {
	j, _, err := s.stub.Replay(ctx, id, key)
	return j, s.created, err
}

func TestReplayRoutes(t *testing.T) {
	var logs bytes.Buffer
	s := &replayStub{created: true}
	calls := 0
	h := NewWithPublisher(s, nil, time.Minute, slog.New(slog.NewJSONHandler(&logs, nil)), func(context.Context) { calls++ })
	path := deadBase + "/" + uuid
	replay := path + "/replay"
	for _, q := range []string{"?status=pending", "?status=dead_letter", "?limit=101", "?offset=1000001", "?offset=-1", "?limit=1&limit=2", "?limit=x", "?x=y"} {
		expect(t, request(h, "GET", deadBase+q, ""), 400, "invalid_request")
	}
	list := read[jobList](t, request(h, "GET", deadBase, ""), 200)
	if list.Limit != 20 || list.Offset != 0 || !list.HasMore || list.Jobs[0].Status != job.DeadLetter {
		t.Fatal("dead-letter page")
	}
	expect(t, request(h, "GET", deadBase+"/bad", ""), 400, "invalid_request")
	expect(t, request(h, "GET", path+"?x=1", ""), 400, "invalid_request")
	expect(t, request(h, "GET", replay, ""), 405, "method_not_allowed")
	expect(t, request(h, "POST", deadBase+"/bad/replay", "", "key"), 400, "invalid_request")
	expect(t, request(h, "POST", replay+"?x=1", "", "key"), 400, "invalid_request")
	for _, keys := range [][]string{nil, {""}, {"   "}, {"a", "b"}, {"a,b"}, {"a\tb"}, {"\xff"}, {strings.Repeat("a", 257)}} {
		expect(t, request(h, "POST", replay, "", keys...), 400, "invalid_request")
	}
	for _, body := range []string{" ", "null", "[]", "1", "{", "{}{}", "{} null", `{"max_attempts":5}`, `{"payload":"secret"}`} {
		expect(t, request(h, "POST", replay, body, "secret"), 400, "invalid_request")
	}
	expect(t, request(h, "POST", replay, strings.Repeat(" ", 1025), "secret"), 413, "payload_too_large")
	r := httptest.NewRequest(http.MethodPost, replay, strings.NewReader("{}"))
	r.Header.Set("Idempotency-Key", "secret")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	expect(t, w, 415, "unsupported_media_type")
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{postgres.ErrIdempotency, 409, "idempotency_conflict"}, {postgres.ErrConflict, 409, "conflict"}, {postgres.ErrNotFound, 404, "not_found"}, {postgres.ErrUnavailable, 503, "database_unavailable"}, {errors.New("secret"), 500, "internal_error"},
	} {
		s.err = tc.err
		w := request(h, "POST", replay, "", "secret")
		expect(t, w, tc.status, tc.code)
		if strings.Contains(w.Body.String(), "secret") {
			t.Fatal("unsafe response")
		}
	}
	if calls != 0 {
		t.Fatal("published on failure")
	}
	s.err = nil
	r = httptest.NewRequest(http.MethodPost, replay, nil)
	r.Header.Set("Idempotency-Key", strings.Repeat("k", 256))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	got := read[jobResponse](t, w, 201)
	if got.ReplayedFromJobID == nil || *got.ReplayedFromJobID != uuid || w.Header().Get("Location") != base+"/"+childID {
		t.Fatal("lineage or location")
	}
	s.created = false
	w = request(h, "POST", replay, " { } ", "secret")
	expect(t, w, 200, "")
	if calls != 1 || w.Header().Get("Location") != "" || strings.Contains(logs.String(), "secret") {
		t.Fatal("logging or notification")
	}
}

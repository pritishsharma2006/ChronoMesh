package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
	"github.com/pritishsharma2006/ChronoMesh/internal/scheduler"
)

const schedulePath = "/api/v1/schedules"
const cronField = `"cron_expression":"0 9 * * 1-5"`

type scheduleStub struct {
	s job.RecurringSchedule
}

func (st *scheduleStub) Create(ctx context.Context, task job.Task, expr string) (job.RecurringSchedule, error) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	next, err := scheduler.Next(expr, now)
	st.s = job.RecurringSchedule{ID: uuid, Task: task, CronExpression: expr, NextRunAt: next, Enabled: true, CreatedAt: now, UpdatedAt: now}
	return st.s, err
}
func (st *scheduleStub) Get(_ context.Context, id string) (job.RecurringSchedule, error) {
	if id != st.s.ID {
		return job.RecurringSchedule{}, postgres.ErrNotFound
	}
	return st.s, nil
}
func (st *scheduleStub) List(_ context.Context, o postgres.ScheduleOptions) ([]postgres.ScheduleSummary, bool, error) {
	if o.Enabled == nil || !*o.Enabled || o.Offset != 2 || o.Limit != 1 {
		return nil, false, postgres.ErrInvalid
	}
	return []postgres.ScheduleSummary{{ID: st.s.ID, Enabled: true}}, true, nil
}
func (st *scheduleStub) Disable(ctx context.Context, id string) (job.RecurringSchedule, error) {
	st.s.Enabled = false
	return st.Get(ctx, id)
}

func TestScheduleEndpoints(t *testing.T) {
	h := New(nil, new(scheduleStub), time.Minute, slog.New(slog.DiscardHandler))
	checkScheduleInput(t, h)
	w := request(h, "POST", schedulePath, with(cronField))
	created := read[scheduleResponse](t, w, 201)
	path := schedulePath + "/" + uuid
	if w.Header().Get("Location") != path || created.TimeoutMS != 60000 || created.MaxAttempts != 3 || created.Method != "POST" || string(created.Payload) != "{}" || !created.Enabled {
		t.Fatal("invalid schedule defaults")
	}
	read[scheduleResponse](t, request(h, "GET", path, ""), 200)
	list := read[scheduleList](t, request(h, "GET", schedulePath+"?enabled=true&limit=1&offset=2", ""), 200)
	if len(list.Schedules) != 1 || list.Schedules[0].ID != uuid || !list.HasMore {
		t.Fatal("schedule list")
	}
	disabled := read[scheduleResponse](t, request(h, "POST", path+"/disable", ""), 200)
	if disabled.Enabled {
		t.Fatal("still enabled")
	}
}

func checkScheduleInput(t *testing.T, h http.Handler) {
	t.Helper()
	for _, body := range []string{basic, "", with(`"cron_expression":null`), with(`"cron_expression":""`),
		with(`"cron_expression":"@hourly"`), with(`"cron_expression":"0 0 31 2 *"`), with(`"cron_expression":"0 0 0 * * *"`),
		with(cronField + "," + cronField), with(cronField + `,"enabled":true`), with(cronField + `,"id":"x"`),
		with(cronField + `,"scheduled_at":"2030-01-01T00:00:00Z"`), with(cronField + `,"max_attempts":101`),
		with(cronField + `,"method":"TRACE"`), with(cronField + `,"worker_id":"x"`), with(cronField + `,"next_run_at":null`),
		with(cronField + `,"payload":"` + strings.Repeat("a", 1<<20) + `"`), with(cronField) + basic} {
		expect(t, request(h, "POST", schedulePath, body), 400, "invalid_request")
	}
	for _, key := range []string{"", "unsupported"} {
		expect(t, request(h, "POST", schedulePath, with(cronField), key), 400, "invalid_request")
	}
	expect(t, request(h, "POST", schedulePath, strings.Repeat(" ", bodyLimit+1)), 413, "payload_too_large")
	r := httptest.NewRequest("POST", schedulePath, strings.NewReader(with(cronField)))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	expect(t, w, 415, "unsupported_media_type")
	for _, q := range []string{"enabled=0", "enabled=", "enabled=true&enabled=false", "limit=101", "offset=-1", "status=pending"} {
		expect(t, request(h, "GET", schedulePath+"?"+q, ""), 400, "invalid_request")
	}
	expect(t, request(h, "GET", schedulePath+"/bad", ""), 400, "invalid_request")
	expect(t, request(h, "POST", schedulePath+"/bad/disable", ""), 400, "invalid_request")
	expect(t, request(h, "POST", schedulePath+"/"+uuid+"/disable", `{"enabled":true}`), 400, "invalid_request")
	for path, allow := range map[string]string{schedulePath: "GET, HEAD, POST", schedulePath + "/" + uuid: "GET, HEAD", schedulePath + "/" + uuid + "/disable": "POST"} {
		w := request(h, "DELETE", path, "")
		expect(t, w, 405, "method_not_allowed")
		if w.Header().Get("Allow") != allow {
			t.Error("wrong schedule methods")
		}
	}
}

func TestPostgresSchedulesAPI(t *testing.T) {
	p, hs := environment(t)
	h := hs[0]
	checkScheduleInput(t, h)
	path := schedulePath + "/" + uuid
	expect(t, request(h, "GET", path, ""), 404, "not_found")
	expect(t, request(h, "POST", path+"/disable", ""), 404, "not_found")
	empty := read[scheduleList](t, request(h, "GET", schedulePath, ""), 200)
	if empty.Schedules == nil || len(empty.Schedules) != 0 || empty.Limit != 20 || empty.HasMore {
		t.Fatal("empty schedules")
	}
	body := with(cronField + `,"payload":{"n":9007199254740993},"method":"PUT","priority":8,"max_attempts":1`)
	a := read[scheduleResponse](t, request(h, "POST", schedulePath, body), 201)
	b := read[scheduleResponse](t, request(h, "POST", schedulePath, body), 201)
	path = schedulePath + "/" + a.ID
	got := read[scheduleResponse](t, request(hs[1], "GET", path, ""), 200)
	next, err := scheduler.Next(a.CronExpression, a.CreatedAt)
	if err != nil || !next.Equal(got.NextRunAt) || !got.Enabled || got.LastRunAt != nil || got.Priority != 8 || got.TimeoutMS != 300000 || got.Method != "PUT" || got.MaxAttempts != 1 || string(got.Payload) != `{"n":9007199254740993}` {
		t.Fatal("schedule did not round-trip")
	}
	execSQL(t, p, "UPDATE recurring_schedules SET created_at=$1", a.CreatedAt)
	w := request(h, "GET", schedulePath+"?limit=1", "")
	first := read[scheduleList](t, w, 200)
	second := read[scheduleList](t, request(h, "GET", schedulePath+"?limit=1&offset=1", ""), 200)
	if !first.HasMore || second.HasMore || len(first.Schedules) != 1 || len(second.Schedules) != 1 || first.Schedules[0].ID != max(a.ID, b.ID) || second.Schedules[0].ID != min(a.ID, b.ID) || strings.Contains(w.Body.String(), "payload") {
		t.Fatal("schedule pagination")
	}
	off := read[scheduleResponse](t, request(h, "POST", path+"/disable", ""), 200)
	again := read[scheduleResponse](t, request(hs[1], "POST", path+"/disable", ""), 200)
	if off.Enabled || again.Enabled || !off.UpdatedAt.Equal(again.UpdatedAt) || !off.NextRunAt.Equal(a.NextRunAt) {
		t.Fatal("unstable disable")
	}
	for flag, id := range map[string]string{"false": a.ID, "true": b.ID} {
		page := read[scheduleList](t, request(h, "GET", schedulePath+"?limit=100&enabled="+flag, ""), 200)
		if len(page.Schedules) != 1 || page.Schedules[0].ID != id || page.HasMore {
			t.Fatal("wrong enabled filter")
		}
	}
}

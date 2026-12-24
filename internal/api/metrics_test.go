package api

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestPostgresMetrics(t *testing.T) {
	p, hs := environment(t)
	m := observability.New(p)
	h := m.HTTP(hs[0])
	a := failedSource(t, p, h, "https://example.org", "alpha")
	b := failedSource(t, p, h, "https://example.org", "beta")
	read[jobResponse](t, request(h, "POST", base, `{"name":"alpha","target_url":"https://example.org"}`, "alpha"), 200)
	expect(t, request(h, "POST", base, basic, "alpha"), 409, "idempotency_conflict")
	child := read[jobResponse](t, request(h, "POST", deadBase+"/"+a+"/replay", "", "key"), 201)
	read[jobResponse](t, request(h, "POST", deadBase+"/"+a+"/replay", "", "key"), 200)
	expect(t, request(h, "POST", deadBase+"/"+b+"/replay", "", "key"), 409, "idempotency_conflict")
	for range 2 {
		read[jobResponse](t, request(h, "POST", base+"/"+child.ID+"/cancel", ""), 200)
	}
	if _, err := p.Exec(t.Context(), `CREATE FUNCTION abort_call() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'private'; END $$;
 CREATE CONSTRAINT TRIGGER abort_commit AFTER INSERT ON jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION abort_call()`); err != nil {
		t.Fatal(err)
	}
	expect(t, request(h, "POST", deadBase+"/"+a+"/replay", "", "rollback"), 500, "internal_error")
	expect(t, request(h, "POST", base, basic), 500, "internal_error")
	v := testutil.ToFloat64
	if v(m.Cancellations) != 1 || v(m.Submissions.WithLabelValues("created")) != 2 || v(m.Replays.WithLabelValues("created")) != 1 {
		t.Fatal("wrong committed totals")
	}
	for _, out := range []string{"idempotent", "conflict"} {
		if v(m.Submissions.WithLabelValues(out)) != 1 || v(m.Replays.WithLabelValues(out)) != 1 {
			t.Fatal(out)
		}
	}
}

func TestMetricsCardinality(t *testing.T) {
	m := observability.New(nil)
	h := m.HTTP(New(new(stub), nil, time.Minute, slog.New(slog.DiscardHandler)))
	for i := range 200 {
		request(h, "GET", fmt.Sprintf("%s/00000000-0000-4000-8000-%012d", base, i), "")
		request(h, fmt.Sprintf("VERB%d", i), fmt.Sprintf("/unknown/%d", i), "")
		request(h, "POST", base, strings.Replace(basic, "example.org", fmt.Sprintf("private%d.org", i), 1))
	}
	if testutil.CollectAndCount(m.HTTPRequests) != 3 {
		t.Fatal("unbounded series")
	}
}

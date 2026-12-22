package api

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

func TestPostgresClaimAPI(t *testing.T) {
	p, handlers := environment(t)
	h := handlers[1]
	const key = "private-submission-key"
	j := read[jobResponse](t, request(h, "POST", base, basic, key), 201)
	claims, err := postgres.NewJobs(p).Claim(t.Context(), "worker", 1, time.Minute)
	if err != nil || len(claims) != 1 || claims[0].JobID != j.ID {
		t.Fatal("claim failed")
	}
	c := claims[0]
	path := base + "/" + j.ID
	check := func(method, url string) *httptest.ResponseRecorder {
		t.Helper()
		w := request(h, method, url, "")
		for _, secret := range []string{c.ClaimToken, key, "claim_token", "submission_identity", "fingerprint", "postgres://", "SQLSTATE", "job_attempts"} {
			if strings.Contains(w.Body.String(), secret) {
				t.Fatal("exposed private field or database detail")
			}
		}
		return w
	}
	expect(t, check("POST", path+"/cancel"), 409, "conflict")
	detail := read[jobResponse](t, check("GET", path), 200)
	list := read[jobList](t, check("GET", base+"?status=running"), 200)
	page := read[attemptList](t, check("GET", path+"/attempts"), 200)
	if detail.Status != job.Running || detail.AttemptCount != 1 || len(list.Jobs) != 1 || list.Jobs[0].ID != j.ID ||
		len(page.Attempts) != 1 || page.Attempts[0].Status != job.AttemptRunning || page.Attempts[0].ID != c.AttemptID ||
		page.Attempts[0].WorkerID != c.WorkerID || page.Attempts[0].Number != c.AttemptNumber {
		t.Fatal("unexpected public claim state")
	}
	// Force a real query error in this test's private schema.
	if _, err := p.Exec(t.Context(), "ALTER TABLE job_attempts RENAME TO unavailable_attempts"); err != nil {
		t.Fatal("failure setup")
	}
	expect(t, check("GET", path+"/attempts"), 500, "internal_error")
}

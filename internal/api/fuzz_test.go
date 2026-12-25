package api

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func FuzzSubmission(f *testing.F) {
	for _, s := range []string{basic, with(`"payload":[null,1e40]`), with(`"name":"duplicate"`), with(`"max_attempts":101`), with(`"scheduled_at":"0000-01-01T00:00:00Z"`)} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 64<<10 {
			return
		}
		req := httptest.NewRequest("POST", base, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		in, p := submission(httptest.NewRecorder(), req, time.Minute)
		if p != nil {
			return
		}
		if !json.Valid(b) || in.Validate() != nil || !json.Valid(in.Payload) {
			t.Fatal("invalid accepted task")
		}
		if in.ScheduledAt != nil && in.ScheduledAt.Nanosecond()%1000 != 0 {
			t.Fatal("sub-microsecond eligibility")
		}
	})
}

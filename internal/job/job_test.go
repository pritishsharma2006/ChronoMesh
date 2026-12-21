package job

import (
	"strings"
	"testing"
)

func TestStatus(t *testing.T) {
	for _, tc := range []struct {
		s               JobStatus
		valid, terminal bool
	}{
		{"scheduled", true, false}, {"pending", true, false}, {"running", true, false}, {"retry_wait", true, false},
		{"succeeded", true, true}, {"dead_letter", true, true}, {"cancelled", true, true}, {"", false, false}, {"failed", false, false}, {"RUNNING", false, false},
	} {
		if tc.s.Valid() != tc.valid || tc.s.Terminal() != tc.terminal {
			t.Errorf("incorrect classification for %q", tc.s)
		}
	}
}

func TestTarget(t *testing.T) {
	for _, host := range []string{"http://localhost:3000/test", "https://[::1]:443/", "http://127.0.0.1", "https://api-1.example.org./path?a=b"} {
		if !validTarget(host) {
			t.Errorf("rejected %q", host)
		}
	}
	for _, raw := range []string{"", "http://", "https://localhost:abc", "http://[abc]", "http://u:p@host", "http://host#", "http://host/%0A", "http://host?x=%zz", "http://a_b", "http://bad..host", "http://host:65536", "http://" + strings.Repeat("a", 64) + ".org"} {
		if validTarget(raw) {
			t.Errorf("accepted %q", raw)
		}
	}
}

package job

import "testing"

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

package job

import "testing"

func FuzzRetryDecision(f *testing.F) {
	f.Add(uint32(101), uint32(900), uint8(3))
	f.Add(uint32(1), uint32(1), uint8(99))
	f.Fuzz(func(t *testing.T, a, b uint32, n uint8) {
		initial, capMS := int64(a%86400000)+1, int64(b%86400000)+1
		if initial > capMS {
			initial, capMS = capMS, initial
		}
		attempt := int32(n%100) + 1
		p := RetryPolicy{100, initial, capMS}
		d := p.Decide(attempt, ExecutionResult{HTTPStatus: 503, Failure: HTTPStatus})
		want := initial
		for i := int32(1); i < attempt; i++ {
			want = min(capMS, want*2)
		}
		if attempt == 100 {
			if d.Status != DeadLetter || d.DelayMS != 0 {
				t.Fatal("budget exceeded")
			}
		} else if d.Status != RetryWait || d.DelayMS < (want+1)/2 || d.DelayMS > want {
			t.Fatal("outside equal jitter range")
		}
	})
}

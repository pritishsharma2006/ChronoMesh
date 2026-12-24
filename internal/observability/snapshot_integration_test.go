package observability

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pritishsharma2006/ChronoMesh/internal/testdb"
)

func TestPostgresSnapshotRecovery(t *testing.T) {
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(testdb.Isolated(t, ctx))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	_, err = p.Exec(ctx, `CREATE TABLE jobs(status text,scheduled_at timestamptz,attempt_count int,max_attempts int, lease_expires_at timestamptz);
 INSERT INTO jobs VALUES ('pending',now()-interval '1 minute',0,1,null),('pending',now()+interval '1 day',0,2,null),('running',now(),1,2,now()-interval '1 second')`)
	if err != nil {
		t.Fatal(err)
	}
	m := New(p)
	s := &snapshot{metrics: m, timeout: time.Second, read: func(c context.Context) (sample, error) { return readSnapshot(c, p) }}
	m.Registry.MustRegister(s)
	s.refresh(ctx)
	first := s.value.Load()
	if first.counts[1] != 2 || first.eligible != 1 || first.age < 60 || first.expired != 1 {
		t.Fatal(first)
	}
	held, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	before := p.Stat().AcquireCount()
	scrape(m)
	if before != p.Stat().AcquireCount() {
		t.Fatal("scrape acquired a connection")
	}
	s.timeout = 50 * time.Millisecond
	s.refresh(ctx)
	stale := s.value.Load()
	if stale.success != 0 || stale.last != first.last || stale.counts != first.counts {
		t.Fatal("failed refresh lost data")
	}
	held.Release()
	s.timeout = time.Second
	s.refresh(ctx)
	if s.value.Load().success != 1 || p.Stat().AcquiredConns() != 0 {
		t.Fatal("refresh did not recover or leaked connection")
	}
}

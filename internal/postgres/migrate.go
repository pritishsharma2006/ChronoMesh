package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationLock int64 = 721031374022

//go:embed migrations/*.sql
var migrations embed.FS

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return migrate(ctx, pool, migrations)
}

func migrate(ctx context.Context, pool *pgxpool.Pool, files fs.FS) error {
	entries, err := fs.ReadDir(files, "migrations") // sorted by zero-padded version
	if err != nil || len(entries) == 0 {
		return errors.New("missing migrations")
	}
	acquired, err := pool.Acquire(ctx)
	if err != nil {
		return errors.New("cannot acquire migration session")
	}
	// Never return a session holding an advisory lock to the pool.
	conn := acquired.Hijack()
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		conn.Close(closeCtx)
	}()
	if _, err = conn.Exec(ctx, "SELECT pg_advisory_lock($1)", migrationLock); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("cannot acquire migration lock")
	}
	if _, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
 version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return errors.New("cannot initialize schema_migrations")
	}
	last := 0
	for _, entry := range entries {
		prefix, _, ok := strings.Cut(entry.Name(), "_")
		version, err := strconv.Atoi(prefix)
		if !ok || len(prefix) != 4 || err != nil || version <= last {
			return errors.New("invalid or duplicate migration version")
		}
		last = version
		sql, err := fs.ReadFile(files, "migrations/"+entry.Name())
		if err != nil {
			return errors.New("cannot read migration")
		}
		err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			var applied bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)", version).Scan(&applied); err != nil || applied {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "INSERT INTO schema_migrations(version) VALUES($1)", version)
			return err
		})
		if err != nil {
			return fmt.Errorf("migration %04d failed: %w", version, classify(err))
		}
	}
	return nil
}

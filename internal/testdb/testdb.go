// Package testdb provisions isolated PostgreSQL schemas for integration tests.
package testdb

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal("isolated test database operation failed")
	}
}

// Each run owns a fresh schema inside a dedicated test database.
func Isolated(t *testing.T, ctx context.Context) string {
	raw := os.Getenv("TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("set TEST_DATABASE_URL for PostgreSQL tests")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Path != "/chronomesh_test" || u.Hostname() == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("expected dedicated chronomesh_test database")
	}
	for key := range u.Query() {
		if key != "sslmode" {
			t.Fatal("only sslmode is allowed in test URL")
		}
	}
	admin, err := pgxpool.New(ctx, raw)
	must(t, err)
	t.Cleanup(admin.Close)
	var db string
	must(t, admin.QueryRow(ctx, "SELECT current_database()").Scan(&db))
	if db != "chronomesh_test" {
		t.Fatal("refusing non-test database")
	}
	schema := "cm_test_" + strings.ToLower(rand.Text())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		must(t, err)
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

//go:build performance

package observability

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const PerformanceSnapshot = snapshotSQL

func MeasureSnapshot(ctx context.Context, p *pgxpool.Pool) error {
	_, err := readSnapshot(ctx, p)
	return err
}

package postgres

import (
	"context"

	"ledger-engine/internal/reconcile"
)

func (s *Store) Reconcile(ctx context.Context, limit int) (reconcile.Report, error) {
	return reconcile.Run(ctx, s.pool, limit)
}

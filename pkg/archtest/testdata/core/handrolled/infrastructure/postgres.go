package infrastructure

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lalternativefabrique/eventkit/pkg/outbox"

	"example.com/core/handrolled/domain"
)

type PostgresRepository struct {
	pool *pgxpool.Pool
	box  outbox.LeaseStore
}

var _ domain.Repository = (*PostgresRepository)(nil)

func (r *PostgresRepository) Save(ctx context.Context, t *domain.Task) error { return nil }

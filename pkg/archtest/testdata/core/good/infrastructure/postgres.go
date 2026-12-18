package infrastructure

import (
	"context"

	"github.com/google/uuid"

	"github.com/lalternativefabrique/eventkit/pkg/pgstate"

	"example.com/core/good/domain"
)

type Repository struct {
	store *pgstate.Store[uuid.UUID, *domain.Task]
}

var _ domain.Repository = (*Repository)(nil)

func (r *Repository) Save(ctx context.Context, t *domain.Task) error { return r.store.Save(ctx, t) }

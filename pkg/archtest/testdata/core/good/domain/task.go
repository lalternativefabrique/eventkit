package domain

import (
	"context"

	"github.com/google/uuid"

	"github.com/lalternativefabrique/eventkit/pkg/ddd"
)

type Task struct {
	ddd.BaseAggregateRoot[uuid.UUID]
	title string
}

var _ ddd.AggregateRoot[uuid.UUID] = (*Task)(nil)

type Repository interface {
	Save(ctx context.Context, t *Task) error
}

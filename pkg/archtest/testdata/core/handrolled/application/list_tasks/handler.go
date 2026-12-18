package list_tasks

import (
	"context"

	ek "github.com/lalternativefabrique/eventkit/pkg/cqrs"
)

type Query struct{}

type Result struct{}

type Handler struct{}

var _ ek.TypedQueryHandler[Query, Result] = (*Handler)(nil)

func (h *Handler) Handle(ctx context.Context, q Query) (Result, error) { return Result{}, nil }

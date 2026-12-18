package run

import (
	"context"

	"github.com/lalternativefabrique/eventkit/pkg/cqrs"
)

type Command struct{}

type Result struct{}

type Handler struct{}

var _ cqrs.TypedCommandHandler[Command, Result] = (*Handler)(nil)

func (h *Handler) Handle(ctx context.Context, cmd Command) (Result, error) { return Result{}, nil }

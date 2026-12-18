package create_task

import (
	"context"

	"github.com/lalternativefabrique/eventkit/pkg/cqrs"

	"example.com/core/handrolled/domain"
)

type Command struct{ Title string }

type Result struct{}

type Handler struct{ repo domain.Repository }

var _ cqrs.TypedCommandHandler[Command, Result] = (*Handler)(nil)

func (h *Handler) Handle(ctx context.Context, cmd Command) (Result, error) { return Result{}, nil }

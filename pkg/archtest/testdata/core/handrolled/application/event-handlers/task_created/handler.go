package task_created

import (
	"context"

	"github.com/nats-io/nats.go"

	"example.com/core/relay/application/run"
	"github.com/lalternativefabrique/eventkit/pkg/consumer"
)

type Handler struct{ run *run.Handler }

var _ consumer.EventHandler = (*Handler)(nil)

func (h *Handler) Handle(ctx context.Context, msg *nats.Msg) error { return nil }

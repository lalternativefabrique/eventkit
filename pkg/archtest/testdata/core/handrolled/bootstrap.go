package handrolled

import (
	"github.com/nats-io/nats.go"

	"github.com/lalternativefabrique/eventkit/pkg/cqrs"
)

type Service struct {
	commands *cqrs.CommandRouter
	nc       *nats.Conn
}

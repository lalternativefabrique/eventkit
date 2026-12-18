package infrastructure

import (
	"github.com/nats-io/nats.go"

	goodinfra "example.com/core/good/infrastructure"
)

type Repo struct {
	js   nats.JetStreamContext
	good *goodinfra.PostgresRepository
}

func (r *Repo) Save() { r.js.Publish("integration.thing.saved", nil) }

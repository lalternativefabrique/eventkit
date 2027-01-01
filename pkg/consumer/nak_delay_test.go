package consumer

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type triedMsg struct {
	jetstream.Msg
	tries uint64
}

func (m triedMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: m.tries}, nil
}

func TestOnlyTheLastTryComesBackAtOnce(t *testing.T) {
	steps := []time.Duration{time.Minute, time.Hour}
	for _, c := range []struct {
		tries uint64
		max   int
		want  time.Duration
	}{{1, 4, time.Minute}, {3, 4, time.Minute}, {4, 4, 0}, {50, -1, time.Minute}} {
		if got := nakDelay(triedMsg{tries: c.tries}, steps, c.max); got != c.want {
			t.Errorf("try %d of %d waits %v, want %v", c.tries, c.max, got, c.want)
		}
	}
	if got := nakDelay(triedMsg{tries: 1}, nil, 4); got != 0 {
		t.Errorf("waits %v without a schedule", got)
	}
}

package queue

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// When a replica is down an ordered consumer can time out even though
// the leader answers GetMsg. Read at most one batch this way, with the
// same snapshot end as the consumer. Return false before sending anything
// if the requested range needs the ordinary consumer.
func (q *Queue) replayShort(ctx context.Context, state jetstream.StreamState, start jetstream.OrderedConsumerConfig, fn func(*nats.Msg)) (bool, error) {
	const batch = 256
	from := max(state.FirstSeq, start.OptStartSeq)
	if from > state.LastSeq {
		return true, nil
	}
	if state.LastSeq-from >= batch {
		if start.OptStartTime == nil {
			return false, nil
		}
		// A recent time-based read can fit even on a long-lived stream.
		boundary := state.LastSeq - batch
		m, err := q.stream.GetMsg(ctx, boundary)
		if err != nil || !m.Time.Before(*start.OptStartTime) {
			return false, nil
		}
		from = boundary + 1
	}
	for seq := from; seq <= state.LastSeq; seq++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		msg, err := q.stream.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if start.OptStartTime != nil && msg.Time.Before(*start.OptStartTime) {
			continue
		}
		if start.FilterSubjects == nil {
			fn(q.liveMessage(msg))
			continue
		}
		for _, filter := range start.FilterSubjects {
			if covers(filter, msg.Subject) {
				fn(q.liveMessage(msg))
				break
			}
		}
	}
	return true, nil
}

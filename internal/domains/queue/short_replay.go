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
	// FirstSeqSince has a three-second deadline. Seek within the bounded
	// tail instead of transferring up to 256 old payloads on every retry.
	// WithGetMsgSubject returns the next matching sequence across holes.
	all := Subject(q.Prefix, ">")
	if start.OptStartTime != nil {
		hi := state.LastSeq
		for from < hi {
			mid := from + (hi-from)/2
			msg, err := q.stream.GetMsg(ctx, mid, jetstream.WithGetMsgSubject(all))
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if msg.Time.Before(*start.OptStartTime) {
				from = msg.Sequence + 1
			} else {
				hi = mid
			}
		}
	}
	filter := all
	if len(start.FilterSubjects) == 1 {
		filter = start.FilterSubjects[0]
	}
	for from <= state.LastSeq {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		msg, err := q.stream.GetMsg(ctx, from, jetstream.WithGetMsgSubject(filter))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			break
		}
		if err != nil {
			return false, err
		}
		if msg.Sequence > state.LastSeq {
			break
		}
		from = msg.Sequence + 1
		if start.OptStartTime != nil && msg.Time.Before(*start.OptStartTime) {
			continue
		}
		if start.FilterSubjects == nil {
			fn(q.liveMessage(msg))
			continue
		}
		for _, f := range start.FilterSubjects {
			if covers(f, msg.Subject) {
				fn(q.liveMessage(msg))
				break
			}
		}
	}
	return true, nil
}

package queue

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TryReplay reserves the next replay slot for one shared subscription.
// A positive delay means try again. The membership bucket already follows
// the queue's namespace, replicas and expiry. "pace." is disjoint from
// members, locks and start positions. No per-message history is retained.
func (m *Members) TryReplay(ctx context.Context, filter string, interval time.Duration) (time.Duration, error) {
	key := "pace." + groupHash(filter)
	entry, err := m.KV.Get(ctx, key)
	var revision uint64
	switch {
	case err == nil:
		if left := interval - time.Since(entry.Created()); left > 0 {
			return left, nil
		}
		revision = entry.Revision()
	case !errors.Is(err, jetstream.ErrKeyNotFound):
		return 0, err
	}
	// A stale read or two simultaneous takers cannot grant the same slot.
	// Use Create on the first write so a tombstone can be replaced too.
	if revision == 0 {
		_, err = m.KV.Create(ctx, key, nil)
	} else {
		_, err = m.KV.Update(ctx, key, nil, revision)
	}
	if errors.Is(err, jetstream.ErrKeyExists) {
		return min(time.Millisecond, interval), nil
	}
	return 0, err
}

package broker

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/taumatix/natsmqtt5/internal/domains/queue"
)

// ReplayPacing starts when a pulled message has waited After in JetStream.
// Interval separates replay grants across all members of this subscription.
type ReplayPacing struct {
	After, Interval time.Duration
}

// One pull goroutine owns this state. Once behind, include the fresh tail
// of the backlog until the consumer reports no more messages waiting.
type sharedPacer struct {
	rule       ReplayPacing
	catchingUp bool
	refreshAt  time.Time
	liveAfter  time.Time
}

// before runs on the puller, never the connection's delivery goroutine.
// Leave other subscriptions free to deliver while this one waits.
func (p *sharedPacer) before(c *conn, sub *subscription, meta *jetstream.MsgMetadata, pending []jetstream.Msg) error {
	// NumPending was sampled at fetch time. A new message can have
	// arrived while the last one waited for its slot. Do not let it
	// follow that last grant immediately, even if it is still fresh.
	if !p.catchingUp && time.Now().After(p.liveAfter) && time.Since(meta.Timestamp) < p.rule.After {
		return nil
	}
	p.catchingUp = true
	for {
		if c.isClosed() || !sub.live.Load() {
			return context.Canceled
		}
		// A batch may wait longer than AckWait. Renew only messages still
		// owned by the puller; the session takes over once sent.
		if !time.Now().Before(p.refreshAt) {
			for _, m := range pending {
				if err := m.InProgress(); err != nil {
					return err
				}
			}
			p.refreshAt = time.Now().Add(queue.SharedAckWait / 3)
		}
		ctx, cancel := context.WithTimeout(context.Background(), natsFlushTimeout)
		delay, err := c.broker.queue.Load().Members.TryReplay(ctx, sub.filter, p.rule.Interval)
		cancel()
		if err != nil {
			return err
		}
		if delay == 0 {
			p.liveAfter = time.Now().Add(p.rule.Interval)
			p.catchingUp = meta.NumPending != 0 || len(pending) > 1
			return nil
		}
		select {
		case <-c.done:
			return context.Canceled
		case <-time.After(min(delay, time.Until(p.refreshAt))):
		}
	}
}

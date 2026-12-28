package broker_test

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

func paceJobs(after, interval time.Duration) func(*broker.Options) {
	return func(o *broker.Options) {
		o.SharedReplayPacing = map[string]broker.ReplayPacing{group: {After: after, Interval: interval}}
	}
}

func TestSharedReplayPacingLeavesFreshBatchesAlone(t *testing.T) {
	b, addr, _ := startBrokerHandle(t, startNATS(t), paceJobs(time.Minute, time.Minute))
	var batched atomic.Bool
	broker.SetSharedFetchHook(b, func(asked, _ int) {
		if asked > 1 {
			batched.Store(true)
		}
	})
	m := dialRaw(t, addr)
	m.connect(rawConnect("live", 300))
	m.subscribe(group, packet.QoS1)
	publishJobs(t, addr, 8)
	// Read all eight before sending *any* PUBACK. A replay wait or a
	// one-at-a-time consumer would hit the client's five second deadline.
	for i := range 8 {
		require.Equal(t, fmt.Sprintf("job-%d", i), string(m.expectPublish().Payload))
	}
	require.True(t, batched.Load())
}

func TestSharedReplayPacingDrainsThenReturnsToLive(t *testing.T) {
	var logs syncBuffer
	const delay = 150 * time.Millisecond
	addr := startBroker(t, startNATS(t), loggingBroker(t, &logs), paceJobs(400*time.Millisecond, delay))
	m := dialRaw(t, addr)
	m.connect(rawConnect("offline", 300))
	m.subscribe(group, packet.QoS1)
	m.drop()
	waitDetached(t, &logs, "offline")
	publishJobs(t, addr, 4)
	pub, _ := connectClient(t, addr, connectOpts("tail"))
	time.Sleep(450 * time.Millisecond)
	back := dialRaw(t, addr)
	require.True(t, back.connect(rawConnect("offline", 300)).SessionPresent)
	var first time.Time
	for i := range 4 {
		p := back.expectPublish()
		if i == 0 {
			first = time.Now()
		}
		if i == 2 {
			// The last job was fetched with NumPending == 0, but a fresh
			// publish can arrive during the wait for its grant.
			pub.publish(&paho.Publish{Topic: "jobs/x", QoS: 1, Payload: []byte("tail")})
		}
		require.Equal(t, fmt.Sprintf("job-%d", i), string(p.Payload))
		back.send(&packet.Puback{Ack: packet.Ack{PacketID: p.PacketID}})
	}
	require.GreaterOrEqual(t, time.Since(first), 3*delay-40*time.Millisecond)
	last := time.Now()
	require.Equal(t, []string{"tail"}, back.collectPublishes(1))
	require.GreaterOrEqual(t, time.Since(last), delay-40*time.Millisecond)
	time.Sleep(delay + 20*time.Millisecond)
	publishJobs(t, addr, 6)
	start := time.Now()
	require.Len(t, back.collectPublishes(6), 6)
	require.Less(t, time.Since(start), 4*delay)
}

func TestSharedReplayPacingAcrossBrokers(t *testing.T) {
	url := startNATS(t)
	const delay = 180 * time.Millisecond
	rule := paceJobs(time.Nanosecond, delay)
	a, b := startBroker(t, url, rule), startBroker(t, url, rule)
	one, two := dialRaw(t, a), dialRaw(t, b)
	one.connect(oneAtATime("one", 300))
	two.connect(oneAtATime("two", 300))
	one.subscribe(group, packet.QoS1)
	two.subscribe(group, packet.QoS1)
	start := time.Now()
	publishJobs(t, a, 2)
	// Each member has one slot. Neither can take both jobs. The second
	// grant must wait even though it belongs to another broker.
	x, y := one.expectPublish(), two.expectPublish()
	require.NotEqual(t, string(x.Payload), string(y.Payload))
	require.GreaterOrEqual(t, time.Since(start), delay-15*time.Millisecond)
}

func TestSharedReplayPacingRejectsInvalidOptions(t *testing.T) {
	for _, filter := range []string{"jobs/#", "$share//x", "$share/g/bad#"} {
		_, err := broker.New(broker.Options{SharedReplayPacing: map[string]broker.ReplayPacing{filter: {After: time.Second, Interval: time.Second}}})
		require.ErrorIs(t, err, broker.ErrInvalidOptions)
	}
	var o broker.Options
	paceJobs(time.Second, time.Second)(&o)
	o.DisableOfflineQueue = true
	_, err := broker.New(o)
	require.ErrorIs(t, err, broker.ErrInvalidOptions)
}

// No second copy is held by the first member when it closes during the
// timer. Another broker can finish the batch without waiting for AckWait.
func TestSharedReplayPacingDisconnectReturnsUnsentWork(t *testing.T) {
	url := startNATS(t)
	var logs syncBuffer
	rule := paceJobs(time.Nanosecond, 400*time.Millisecond)
	a := startBroker(t, url, rule, loggingBroker(t, &logs))
	b := startBroker(t, url, rule)
	m := dialRaw(t, a)
	m.connect(rawConnect("leaving", 300))
	m.subscribe(group, packet.QoS1)
	publishJobs(t, a, 3)
	first := m.expectPublish()
	m.send(&packet.Puback{Ack: packet.Ack{PacketID: first.PacketID}})
	m.drop()
	waitDetached(t, &logs, "leaving")
	n := dialRaw(t, b)
	n.connect(rawConnect("replacement", 300))
	n.subscribe(group, packet.QoS1)
	require.ElementsMatch(t, []string{"job-0", "job-1", "job-2"}, append(n.collectPublishes(2), string(first.Payload)))
}

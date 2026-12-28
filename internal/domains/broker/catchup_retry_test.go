package broker_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
	"github.com/taumatix/natsmqtt5/internal/domains/packet"
)

// The next queued batch fails after NATS already reconnected. There is
// no further reconnect to wake the reader. The test injects only the pull
// failure while a real MQTT client holds the first batch [MQTT-4.6.0-6].
func TestCatchUpRetriesAfterNATSHasAlreadyReconnected(t *testing.T) {
	natsURL := startNATS(t)
	proxy := newDropProxy(t, natsURL)
	subBroker, subAddr, _ := startBrokerHandle(t, proxy.url(), quickReconnect, withReconnectCatchUp)
	pubAddr := startBroker(t, natsURL)

	cp := connectOpts("rad-sub")
	cp.Properties = &paho.ConnectProperties{ReceiveMaximum: packet.Uint16(2)}
	sub, _ := connectClient(t, subAddr, cp, manualAck)
	sub.subscribe(paho.SubscribeOptions{Topic: "rad/t", QoS: 1})
	pub, _ := connectClient(t, pubAddr, connectOpts("rad-pub"))

	var want []string
	for i := 0; i < 300; i++ {
		want = append(want, fmt.Sprintf("d%03d", i))
	}
	cutOffAndPublish(t, proxy, subBroker, pub, "rad/t", 1, want...)

	// The read holds at its third message, inside the first fetch; the next fetch fails.
	held := []received{sub.expectMessage(), sub.expectMessage()}
	sub.expectNoMessage()
	broker.SetFailedQueueFetches(subBroker, 2)

	var got []string
	for _, m := range held {
		got = append(got, m.Payload)
		require.NoError(t, m.Ack())
	}
	for len(got) < len(want) {
		select {
		case m := <-sub.messages:
			got = append(got, m.Payload)
			require.NoError(t, m.Ack())
		case d := <-sub.disconnects:
			t.Fatalf("the broker closed the client: %v", d)
		case <-time.After(15 * time.Second):
			t.Fatalf("got %d of %d messages, then nothing", len(got), len(want))
		}
	}
	assert.Equal(t, want, got, "every message once and in order")
	sub.expectNoMessage()
}

package broker_test

import (
	"testing"

	"github.com/eclipse/paho.golang/paho"
	"github.com/nats-io/nats.go"

	"github.com/taumatix/natsmqtt5/internal/domains/broker"
)

// Keep a replica offline during replay. Wait for a leader before publishing
// so the test exercises queue reads independently of publish retries.
// The proxy cuts only the reader's NATS connection. Its MQTT client stays
// connected and must see the gap filled in order [MQTT-4.6.0-6].
func TestClusterCatchUpWithAnOfflineReplica(t *testing.T) {
	c := startNATSCluster(t)
	proxy := newDropProxy(t, c.URL(2))
	onlyProxy := func(o *broker.Options) {
		o.NATSOptions = append(o.NATSOptions, nats.IgnoreDiscoveredServers())
	}
	b, reader, _ := startBrokerHandle(t, proxy.url(), clusterReplicas, quickReconnect,
		onlyProxy, withReconnectCatchUp)
	writer := startBroker(t, c.URL(1), clusterReplicas)
	stream := broker.DefaultStreamPrefix + "_queue"
	c.LeadStream(stream, 0)
	sub, _ := connectClient(t, reader, connectOpts("replica-reader"))
	sub.subscribe(paho.SubscribeOptions{Topic: "replica/one", QoS: 1})
	pub, _ := connectClient(t, writer, connectOpts("replica-writer"))
	send := func(payload string) {
		pub.publish(&paho.Publish{Topic: "replica/one", QoS: 1, Payload: []byte(payload)})
	}
	send("before")
	sub.expectPayloads("before")
	c.StopServer(0, false)
	c.AwaitStreamLeader(stream)
	cutOffAndPublish(t, proxy, b, pub, "replica/one", 1, "first", "second")
	send("after")
	sub.expectPayloads("first", "second", "after")
}

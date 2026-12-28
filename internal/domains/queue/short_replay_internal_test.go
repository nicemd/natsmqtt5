package queue

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	server "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/taumatix/natsmqtt5/internal/domains/natsmsg"
)

// Count actual JetStream requests and optionally delay each response.
type measuredStream struct {
	jetstream.Stream
	calls atomic.Int64
	delay time.Duration
}

func (s *measuredStream) GetMsg(ctx context.Context, seq uint64, opts ...jetstream.GetMsgOpt) (*jetstream.RawStreamMsg, error) {
	s.calls.Add(1)
	if s.delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(s.delay):
		}
	}
	return s.Stream.GetMsg(ctx, seq, opts...)
}

func TestShortReplayBoundsAndFilters(t *testing.T) {
	ctx := t.Context()
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(srv.Shutdown)
	require.True(t, srv.ReadyForConnections(10*time.Second))
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "short", Subjects: []string{Subject("p", ">")}, Storage: jetstream.MemoryStorage})
	require.NoError(t, err)
	for i := 1; i <= 257; i++ {
		_, err = js.Publish(ctx, Subject("p", fmt.Sprintf("devices.%d", i)), []byte("data"))
		require.NoError(t, err)
	}
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	s := &measuredStream{Stream: stream}
	q := &Queue{Prefix: "p", stream: s}
	for _, n := range []uint64{255, 256, 257} {
		got := 0
		done, err := q.replayShort(ctx, info.State, jetstream.OrderedConsumerConfig{OptStartSeq: 258 - n}, func(*nats.Msg) { got++ })
		require.NoError(t, err)
		require.Equal(t, n <= 256, done)
		if n == 257 {
			require.Zero(t, got)
		} else {
			require.EqualValues(t, n, got)
		}
	}
	require.NoError(t, stream.DeleteMsg(ctx, 130))
	m, err := stream.GetMsg(ctx, 256)
	require.NoError(t, err)
	s.calls.Store(0)
	s.delay = 15 * time.Millisecond
	limited, cancel := context.WithTimeout(ctx, firstSeqReadTimeout)
	defer cancel()
	var seqs []uint64
	collect := func(m *nats.Msg) { seqs = append(seqs, natsmsg.QueueSeq(m)) }
	done, err := q.replayShort(limited, info.State, jetstream.OrderedConsumerConfig{OptStartTime: &m.Time}, collect)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, []uint64{256, 257}, seqs)
	require.LessOrEqual(t, s.calls.Load(), int64(11))
	t.Logf("time seek and two deliveries with 15ms added per read: %d requests", s.calls.Load())
	s.delay = 0
	seqs = nil
	done, err = q.replayShort(ctx, info.State, jetstream.OrderedConsumerConfig{OptStartSeq: 129, FilterSubjects: []string{Subject("p", "devices.129"), Subject("p", "devices.131")}}, collect)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, []uint64{129, 131}, seqs)
	s.calls.Store(0)
	const readers = 100
	results := make(chan bool, readers)
	for i := 2; i < readers+2; i++ {
		go func() {
			var got []string
			topic := fmt.Sprintf("devices.%d", i)
			ok, err := q.replayShort(ctx, info.State, jetstream.OrderedConsumerConfig{OptStartSeq: 2, FilterSubjects: []string{Subject("p", topic)}}, func(msg *nats.Msg) { got = append(got, msg.Subject) })
			results <- ok && err == nil && len(got) == 1 && got[0] == "p."+topic
		}()
	}
	for range readers {
		require.True(t, <-results)
	}
	t.Logf("%d concurrent single-filter reads: %d requests", readers, s.calls.Load())
	require.LessOrEqual(t, s.calls.Load(), int64(2*readers))
}

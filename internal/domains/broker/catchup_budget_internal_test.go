package broker

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

func TestCatchUpRetryWindowTracksProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &conn{sess: &session{}, logger: slog.New(slog.DiscardHandler)}
		var next uint64
		calls := 0
		var progressed time.Time
		_, err := c.readWithProgress(t.Context(), func() bool { return false }, func() uint64 { return next }, func() (uint64, error) {
			calls++
			switch calls {
			case 1:
				time.Sleep(readRetryFor + time.Second)
			case 2:
				time.Sleep(readRetryFor + time.Second)
				next++
				progressed = time.Now()
			case 3:
				if elapsed := time.Since(progressed); elapsed != readRetryFirst {
					t.Fatalf("backoff after progress: %v", elapsed)
				}
			}
			if calls > 50 {
				t.Fatal("unbounded retries without progress")
			}
			return 0, context.DeadlineExceeded
		})
		if err != context.DeadlineExceeded || calls < 3 {
			t.Fatalf("got %v after %d attempts", err, calls)
		}
		if elapsed := time.Since(progressed); elapsed > readRetryFor || elapsed < readRetryFor-readRetryMax {
			t.Fatalf("stalled read retried for %v", elapsed)
		}
	})
}

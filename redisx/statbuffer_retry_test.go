package redisx

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestStatRetryDelay(t *testing.T) {
	var d time.Duration
	for _, want := range []time.Duration{5, 10, 20, 40, 60, 60} {
		d = statRetryDelay(5*time.Second, d)
		if d != want*time.Second {
			t.Fatalf("delay = %v, want %v", d, want*time.Second)
		}
	}
	if got := statRetryDelay(2*time.Minute, 2*time.Minute); got != 2*time.Minute {
		t.Errorf("long interval delay = %v", got)
	}
}

func TestStatBufferBacksOffFailedBackgroundFlushes(t *testing.T) {
	_, c := testClient(t)
	ctx := context.Background()
	var fail atomic.Bool
	fail.Store(true)
	calls := make(chan time.Time, 100)
	b := newTestStat(t, c, StatBufferOptions{Name: "backoff", FlushInterval: 100 * time.Millisecond, Threshold: 100000},
		func(context.Context, StatBatch) error {
			select {
			case calls <- time.Now():
			default:
			}
			if fail.Load() {
				return errors.New("down")
			}
			return nil
		})
	b.Start()
	defer b.Stop()
	if err := b.Incr(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	next := func() time.Time {
		t.Helper()
		select {
		case at := <-calls:
			return at
		case <-time.After(5 * time.Second):
			t.Fatal("no flush")
			return time.Time{}
		}
	}
	first := next()
	second := next()
	third := next()
	if d := second.Sub(first); d < 90*time.Millisecond {
		t.Errorf("first retry after %v", d)
	}
	if d := third.Sub(second); d < 190*time.Millisecond {
		t.Errorf("second retry after %v, want at least 200ms", d)
	}

	// A manual flush runs immediately and resets the backoff.
	fail.Store(false)
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for len(calls) > 0 {
		<-calls
	}
	if err := b.Incr(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	next()
}

func TestStatBufferStopCancelsBackgroundFlush(t *testing.T) {
	_, c := testClient(t)
	ctx := context.Background()
	entered := make(chan struct{})
	b := newTestStat(t, c, StatBufferOptions{Name: "stop-cancel", FlushInterval: time.Hour, Threshold: 1, FlushTimeout: time.Minute},
		func(ctx context.Context, _ StatBatch) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		})
	b.Start()
	if err := b.Incr(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("background flush did not start")
	}
	done := make(chan struct{})
	go func() {
		b.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		b.cancelBg()
		t.Fatal("Stop did not cancel the background flush")
	}
	id, err := b.PendingBatch(ctx)
	if err != nil || id == "" {
		t.Fatalf("pending batch = %q, %v; want the canceled batch", id, err)
	}
}

func TestStatBufferLockTimeoutMetric(t *testing.T) {
	_, c := testClient(t)
	b := newTestStat(t, c, StatBufferOptions{Name: "lock-timeout"}, func(context.Context, StatBatch) error { return nil })
	b.flushLock <- struct{}{}
	defer b.unlockFlush()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("flush = %v", err)
	}
	if got := statMetric(t, "stat_buffer_flush_total", "lock-timeout", "error"); got != 1 {
		t.Errorf("error metric = %v, want 1", got)
	}
}

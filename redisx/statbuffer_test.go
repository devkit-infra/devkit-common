package redisx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func statClients(t *testing.T, fn func(t *testing.T, rdb *redis.Client)) {
	t.Run("miniredis", func(t *testing.T) {
		_, c := testClient(t)
		fn(t, c)
	})
	t.Run("server", func(t *testing.T) {
		addr := os.Getenv("REDIS_TEST_ADDR")
		if addr == "" {
			t.Skip("REDIS_TEST_ADDR not set")
		}
		zlogtest.Discard(t)
		c, err := Open(context.Background(), Target{Addr: addr}, Config{}, fmt.Sprintf("stat-test-%d", time.Now().UnixNano()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		fn(t, c)
	})
}

func newTestStat(t *testing.T, c *redis.Client, opts StatBufferOptions, sink StatSink) *StatBuffer {
	t.Helper()
	if opts.Name == "" {
		opts.Name = "views"
	}
	b, err := NewStatBuffer(c, opts, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = b.rdb.Del(context.Background(), b.keys...).Err()
	})
	return b
}

func waitStat(t *testing.T, ch <-chan StatBatch) StatBatch {
	t.Helper()
	select {
	case b := <-ch:
		return b
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a flush")
		return StatBatch{}
	}
}

func TestStatBufferRetriesPendingBatch(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		var seen []StatBatch
		fail := true
		b := newTestStat(t, c, StatBufferOptions{}, func(_ context.Context, batch StatBatch) error {
			seen = append(seen, batch)
			if fail {
				return errors.New("storage down")
			}
			return nil
		})
		if err := b.Add(ctx, "a", 2); err != nil {
			t.Fatal(err)
		}
		if err := b.Incr(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		if err := b.Add(ctx, "big", 1<<60); err != nil {
			t.Fatal(err)
		}
		if got := c.HGet(ctx, b.keys[0], "a").Val(); got != "3" {
			t.Fatalf("aggregated value = %q", got)
		}
		if err := b.Flush(ctx); err == nil {
			t.Fatal("failed persistence returned no error")
		}
		if c.Exists(ctx, b.keys[2]).Val() != 1 {
			t.Fatal("pending batch was deleted after a failure")
		}
		if err := b.Add(ctx, "a", 5); err != nil {
			t.Fatal(err)
		}

		// A new process recovers the pending batch with the same id.
		fail = false
		restarted, err := NewStatBuffer(c, StatBufferOptions{Name: "views"}, b.sink)
		if err != nil {
			t.Fatal(err)
		}
		if err := restarted.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if len(seen) != 3 {
			t.Fatalf("deliveries: %+v", seen)
		}
		if seen[1].ID != seen[0].ID || seen[1].Values["a"] != 3 || seen[1].Values["big"] != 1<<60 {
			t.Fatalf("retry changed the batch: %+v", seen)
		}
		if seen[2].ID == seen[0].ID || seen[2].Values["a"] != 5 {
			t.Fatalf("new increments: %+v", seen[2])
		}
		if n := c.Exists(ctx, b.keys...).Val(); n != 0 {
			t.Fatalf("%d keys remain after success", n)
		}
		if err := restarted.Flush(ctx); err != nil || len(seen) != 3 {
			t.Fatalf("empty flush: %v, %d deliveries", err, len(seen))
		}
	})
}

func TestStatBufferStaleAcknowledgement(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		var b *StatBuffer
		first := true
		b = newTestStat(t, c, StatBufferOptions{}, func(ctx context.Context, batch StatBatch) error {
			if !first {
				return nil
			}
			first = false
			// Another replica acknowledged this batch and created a new one.
			if err := statAck.Run(ctx, c, b.keys, batch.ID).Err(); err != nil {
				return err
			}
			if err := b.Incr(ctx, "next"); err != nil {
				return err
			}
			return statExtract.Run(ctx, c, b.keys, "other-batch").Err()
		})
		if err := b.Incr(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		if err := b.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if got := c.Get(ctx, b.keys[3]).Val(); got != "other-batch" {
			t.Fatalf("stale acknowledgement removed another batch: %q", got)
		}
	})
}

func TestStatBufferPeriodicAndThreshold(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		t.Run("periodic", func(t *testing.T) {
			ch := make(chan StatBatch, 10)
			b := newTestStat(t, c, StatBufferOptions{Name: "periodic", FlushInterval: 30 * time.Millisecond},
				func(_ context.Context, batch StatBatch) error { ch <- batch; return nil })
			b.Start()
			defer b.Stop()
			if err := b.Incr(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			if got := waitStat(t, ch); got.Values["a"] != 1 {
				t.Fatalf("%+v", got)
			}
		})
		t.Run("threshold", func(t *testing.T) {
			ch := make(chan StatBatch, 10)
			b := newTestStat(t, c, StatBufferOptions{Name: "threshold", FlushInterval: time.Hour, Threshold: 3},
				func(_ context.Context, batch StatBatch) error { ch <- batch; return nil })
			b.Start()
			defer b.Stop()
			for i := 0; i < 2; i++ {
				if err := b.Incr(ctx, "a"); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case got := <-ch:
				t.Fatalf("flushed before the threshold: %+v", got)
			case <-time.After(80 * time.Millisecond):
			}
			if err := b.Incr(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			if got := waitStat(t, ch); got.Values["a"] != 3 {
				t.Fatalf("%+v", got)
			}
		})
	})
}

func TestStatBufferConcurrentClose(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		var total atomic.Int64
		b := newTestStat(t, c, StatBufferOptions{FlushInterval: 5 * time.Millisecond, Threshold: 10},
			func(_ context.Context, batch StatBatch) error {
				total.Add(batch.Values["a"])
				return nil
			})
		b.Start()
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 25; i++ {
					if err := b.Incr(ctx, "a"); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if total.Load() != 200 {
			t.Fatalf("total = %d, want 200", total.Load())
		}
		if err := b.Incr(ctx, "a"); !errors.Is(err, ErrStatBufferClosed) {
			t.Fatalf("add after close: %v", err)
		}
	})
}

func TestStatBufferValidation(t *testing.T) {
	_, c := testClient(t)
	sink := func(context.Context, StatBatch) error { return nil }
	if _, err := NewStatBuffer(nil, StatBufferOptions{Name: "a"}, sink); err == nil {
		t.Error("nil redis accepted")
	}
	if _, err := NewStatBuffer(c, StatBufferOptions{Name: "a{b}"}, sink); err == nil {
		t.Error("invalid name accepted")
	}
	if _, err := NewStatBuffer(c, StatBufferOptions{Name: "a"}, nil); err == nil {
		t.Error("nil sink accepted")
	}
	b := newTestStat(t, c, StatBufferOptions{}, sink)
	if err := b.Incr(context.Background(), ""); err == nil {
		t.Error("empty key accepted")
	}
}

package redisx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/metricsx"
)

func TestStatBufferLeaseAcrossReplicas(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		entered := make(chan StatBatch, 1)
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()

		a := newTestStat(t, c, StatBufferOptions{Name: "lease"}, func(_ context.Context, batch StatBatch) error {
			entered <- batch
			<-release
			return nil
		})
		var otherCalls atomic.Int32
		b := newTestStat(t, c, StatBufferOptions{Name: "lease"}, func(context.Context, StatBatch) error {
			otherCalls.Add(1)
			return nil
		})
		if err := a.Incr(ctx, "x"); err != nil {
			t.Fatal(err)
		}
		doneA := make(chan error, 1)
		go func() { doneA <- a.Flush(ctx) }()
		waitStat(t, entered)

		ttl, err := c.PTTL(ctx, a.keys[4]).Result()
		if err != nil || ttl <= 0 {
			t.Fatalf("lease ttl = %v, %v", ttl, err)
		}
		if err := b.backgroundFlush(); !errors.Is(err, errStatSkipped) {
			t.Fatalf("background flush of another replica = %v, want skipped", err)
		}

		short, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
		defer cancel()
		if err := b.Flush(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("explicit flush while held = %v, want deadline exceeded", err)
		}

		if err := b.Incr(ctx, "y"); err != nil {
			t.Fatal(err)
		}
		doneB := make(chan error, 1)
		go func() { doneB <- b.Flush(ctx) }()
		select {
		case err := <-doneB:
			t.Fatalf("explicit flush returned before the holder finished: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		unblock()
		if err := <-doneA; err != nil {
			t.Fatal(err)
		}
		if err := <-doneB; err != nil {
			t.Fatal(err)
		}
		if otherCalls.Load() != 1 {
			t.Errorf("waiting replica flushed %d batches, want 1", otherCalls.Load())
		}
		if n := c.Exists(ctx, a.keys[4]).Val(); n != 0 {
			t.Error("lease remained after flush")
		}
	})
}

func TestStatBufferOnlyOwnerReleasesLease(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		var b *StatBuffer
		b = newTestStat(t, c, StatBufferOptions{Name: "owner"}, func(ctx context.Context, _ StatBatch) error {
			// The lease expired and another replica took it.
			return c.Set(ctx, b.keys[4], "another-owner", time.Minute).Err()
		})
		if err := b.Incr(ctx, "x"); err != nil {
			t.Fatal(err)
		}
		if err := b.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if got := c.Get(ctx, b.keys[4]).Val(); got != "another-owner" {
			t.Fatalf("lease = %q; a previous owner removed another replica's lease", got)
		}
		// Extraction by an owner that lost the lease is refused.
		if err := b.Incr(ctx, "y"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := b.flushOne(ctx, "stale-owner"); err == nil {
			t.Fatal("stale owner extracted a batch")
		}
		if c.Exists(ctx, b.keys[0]).Val() != 1 {
			t.Fatal("stale owner moved the active increments")
		}
	})
}

func TestStatBufferTakesExpiredLease(t *testing.T) {
	mr, c := testClient(t)
	ctx := context.Background()
	calls := 0
	b := newTestStat(t, c, StatBufferOptions{Name: "expired"}, func(context.Context, StatBatch) error {
		calls++
		return nil
	})
	if err := b.Incr(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, b.keys[4], "crashed", time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if err := b.backgroundFlush(); !errors.Is(err, errStatSkipped) {
		t.Fatalf("flush = %v", err)
	}
	mr.FastForward(2 * time.Second)
	if err := b.backgroundFlush(); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d", calls)
	}
}

func TestStatBufferFieldThresholdAndRetryTimeout(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		var mu sync.Mutex
		var budgets []time.Duration
		fail := true
		got := make(chan StatBatch, 10)
		b := newTestStat(t, c, StatBufferOptions{
			Name: "fields", FlushInterval: time.Hour, Threshold: 100000, FieldThreshold: 3, FlushTimeout: time.Second,
		}, func(ctx context.Context, batch StatBatch) error {
			mu.Lock()
			defer mu.Unlock()
			if d, ok := ctx.Deadline(); ok {
				budgets = append(budgets, time.Until(d))
			}
			if fail {
				return errors.New("storage down")
			}
			select {
			case got <- batch:
			default:
			}
			return nil
		})

		// Manual buffer: record budgets through background flushes.
		for i := 0; i < 3; i++ {
			if err := b.Incr(ctx, fmt.Sprintf("k%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		if len(b.trigger) != 1 {
			t.Fatal("reaching the field threshold did not trigger a flush")
		}
		<-b.trigger

		want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second}
		for range want {
			if err := b.backgroundFlush(); err == nil {
				t.Fatal("expected failure")
			}
		}
		mu.Lock()
		for i, w := range want {
			if i >= len(budgets) {
				mu.Unlock()
				t.Fatalf("only %d attempts", len(budgets))
			}
			if budgets[i] > w || budgets[i] < w-500*time.Millisecond {
				t.Errorf("attempt %d budget = %v, want about %v", i, budgets[i], w)
			}
		}
		fail = false
		mu.Unlock()
		if err := b.backgroundFlush(); err != nil {
			t.Fatal(err)
		}
		waitStat(t, got)
		if got := b.currentFlushTimeout(); got != time.Second {
			t.Errorf("timeout after success = %v", got)
		}
		if n := c.Exists(ctx, b.keys[5]).Val(); n != 0 {
			t.Error("retry count remained after success")
		}

		// The background loop itself flushes on the field threshold.
		for i := 0; i < 3; i++ {
			if err := b.Incr(ctx, fmt.Sprintf("n%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		b.Start()
		if batch := waitStat(t, got); len(batch.Values) != 3 {
			t.Errorf("batch fields = %d", len(batch.Values))
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStatBufferShutdownCancelsSlowFlushAndFlushesRest(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		entered := make(chan struct{}, 1)
		var calls atomic.Int32
		var total atomic.Int64
		b := newTestStat(t, c, StatBufferOptions{Name: "closing", FlushInterval: time.Hour, Threshold: 1, FlushTimeout: 2 * time.Second},
			func(ctx context.Context, batch StatBatch) error {
				if calls.Add(1) == 1 {
					entered <- struct{}{}
					<-ctx.Done()
					return ctx.Err()
				}
				for _, v := range batch.Values {
					total.Add(v)
				}
				return nil
			})
		if got := b.CloseTimeout(); got < 2*b.opts.FlushTimeout {
			t.Errorf("close timeout %v is shorter than two flush timeouts", got)
		}
		b.Start()
		if err := b.Incr(ctx, "x"); err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("background flush did not start")
		}
		if err := b.Add(ctx, "y", 2); err != nil {
			t.Fatal(err)
		}
		closeCtx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
		defer cancel()
		if err := b.CloseContext(closeCtx); err != nil {
			t.Fatalf("close: %v", err)
		}
		if total.Load() != 3 {
			t.Fatalf("persisted %d, want 3", total.Load())
		}
	})
}

func TestStatBufferShutdownWaitsForOtherReplica(t *testing.T) {
	statClients(t, func(t *testing.T, c *redis.Client) {
		ctx := context.Background()
		var calls atomic.Int32
		b := newTestStat(t, c, StatBufferOptions{Name: "close-wait"}, func(context.Context, StatBatch) error {
			calls.Add(1)
			return nil
		})
		if err := b.Incr(ctx, "x"); err != nil {
			t.Fatal(err)
		}
		if err := c.Set(ctx, b.keys[4], "other", time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(80 * time.Millisecond)
			c.Del(ctx, b.keys[4])
		}()
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 {
			t.Fatalf("shutdown flushed %d batches, want 1", calls.Load())
		}
	})
}

func statMetric(t *testing.T, metric, buffer, status string) float64 {
	t.Helper()
	families, err := metricsx.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	for _, f := range families {
		if f.GetName() != metric {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["buffer"] != buffer || (status != "" && labels["status"] != status) {
				continue
			}
			switch {
			case m.Counter != nil:
				sum += m.Counter.GetValue()
			case m.Histogram != nil:
				sum += float64(m.Histogram.GetSampleCount())
			}
		}
	}
	return sum
}

func TestStatBufferMetrics(t *testing.T) {
	_, c := testClient(t)
	ctx := context.Background()
	fail := false
	b := newTestStat(t, c, StatBufferOptions{Name: "metrics"}, func(context.Context, StatBatch) error {
		if fail {
			return errors.New("down")
		}
		return nil
	})
	if err := b.Incr(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	fail = true
	if err := b.Incr(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(ctx); err == nil {
		t.Fatal("expected failure")
	}
	if err := c.Set(ctx, b.keys[4], "other", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	_ = b.backgroundFlush()

	for status, want := range map[string]float64{"success": 1, "error": 1, "skipped": 1} {
		if got := statMetric(t, "stat_buffer_flush_total", "metrics", status); got != want {
			t.Errorf("%s = %v, want %v", status, got, want)
		}
	}
	if got := statMetric(t, "stat_buffer_flush_duration_seconds", "metrics", ""); got != 2 {
		t.Errorf("duration samples = %v, want 2", got)
	}
	if got := statMetric(t, "stat_buffer_batch_size", "metrics", ""); got != 2 {
		t.Errorf("batch size samples = %v, want 2", got)
	}
}

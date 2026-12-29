package redisx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func newTestSliding(t *testing.T, rdb redis.Scripter, opts SlidingLimiterOptions) *SlidingLimiter {
	t.Helper()
	if opts.Name == "" {
		opts.Name = "test-sliding"
	}
	if opts.Window == 0 {
		opts.Window = 10 * time.Second
	}
	if opts.Limit == 0 {
		opts.Limit = 2
	}
	l, err := NewSlidingLimiter(rdb, opts)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func allowSliding(t *testing.T, l *SlidingLimiter, dimensions ...string) SlidingLimitResult {
	t.Helper()
	res, err := l.Allow(context.Background(), dimensions...)
	if err != nil {
		t.Fatalf("Allow(%q): %v", dimensions, err)
	}
	return res
}

func TestSlidingLimiterWindow(t *testing.T) {
	srv, c := testClient(t)
	ctx := context.Background()
	start := time.Unix(1800000000, 250000000)
	srv.SetTime(start)
	l := newTestSliding(t, c, SlidingLimiterOptions{Name: "test-window"})
	rejected := metricsx.SlidingLimitRejected.WithLabelValues("test-window")
	before := testutil.ToFloat64(rejected)

	check := func(allowed bool, remaining, retry int) {
		t.Helper()
		got := allowSliding(t, l, "tenant-a", "user-42")
		want := SlidingLimitResult{Allowed: allowed, Limit: 2, Remaining: remaining, RetryAfterSeconds: retry}
		if got != want {
			t.Fatalf("result = %+v, want %+v", got, want)
		}
	}
	check(true, 1, 0)
	key := l.key([]string{"tenant-a", "user-42"})
	entries, err := c.ZRangeWithScores(ctx, key, 0, -1).Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("entries = %v, %v", entries, err)
	}
	if entries[0].Score != float64(start.UnixMicro()) {
		t.Fatalf("score = %.0f, want Redis time %d", entries[0].Score, start.UnixMicro())
	}

	srv.SetTime(start.Add(4 * time.Second))
	check(true, 0, 0)
	srv.SetTime(start.Add(4500 * time.Millisecond))
	check(false, 0, 6)

	// A refused request is not recorded and does not extend the window.
	if n := c.ZCard(ctx, key).Val(); n != 2 {
		t.Fatalf("%d entries after refusal, want 2", n)
	}
	srv.SetTime(start.Add(10*time.Second - time.Microsecond))
	check(false, 0, 1)
	srv.SetTime(start.Add(10 * time.Second))
	check(true, 0, 0)
	check(false, 0, 4)

	if got := testutil.ToFloat64(rejected) - before; got != 3 {
		t.Fatalf("rejected metric increased by %v, want 3", got)
	}
	if ttl := srv.TTL(key); ttl <= 0 || ttl > 10*time.Second+time.Millisecond {
		t.Fatalf("ttl = %v", ttl)
	}
	srv.FastForward(11 * time.Second)
	if srv.Exists(key) {
		t.Fatal("key did not expire")
	}
}

func TestSlidingLimiterDimensions(t *testing.T) {
	_, c := testClient(t)
	l := newTestSliding(t, c, SlidingLimiterOptions{Limit: 1})
	keys := [][]string{
		{"tenant-a", "1"},
		{"tenant-b", "1"},
		{"tenant-a", "2"},
		{"ab", "c"},
		{"a", "bc"},
		{"a:b"},
		{"{account}@example.com"},
	}
	seen := map[string]bool{}
	for _, k := range keys {
		if res := allowSliding(t, l, k...); !res.Allowed {
			t.Errorf("first request for %q refused", k)
		}
		if res := allowSliding(t, l, k...); res.Allowed {
			t.Errorf("second request for %q allowed", k)
		}
		key := l.key(k)
		if seen[key] {
			t.Errorf("duplicate key for %q", k)
		}
		seen[key] = true
		if !strings.HasPrefix(key, "sliding:{") || !strings.HasSuffix(key, "}") ||
			strings.Count(key, "{") != 1 || strings.Count(key, "}") != 1 {
			t.Errorf("key %q has no single hash tag", key)
		}
		if strings.Contains(key, "example.com") {
			t.Errorf("key exposes the dimension: %q", key)
		}
	}
	other := newTestSliding(t, c, SlidingLimiterOptions{Name: "other-sliding", Limit: 1})
	if !allowSliding(t, other, "tenant-a", "1").Allowed {
		t.Error("different limiters share a count")
	}
	otherNS := newTestSliding(t, c, SlidingLimiterOptions{Namespace: "other-service", Limit: 1})
	if !allowSliding(t, otherNS, "tenant-a", "1").Allowed {
		t.Error("different services share a count")
	}

	// Lowering the limit: wait until enough entries expire.
	srv, c2 := testClient(t)
	start := time.Unix(1800000000, 0)
	srv.SetTime(start)
	wide := newTestSliding(t, c2, SlidingLimiterOptions{Limit: 3})
	for i := 0; i < 3; i++ {
		srv.SetTime(start.Add(time.Duration(i) * time.Second))
		allowSliding(t, wide, "x")
	}
	narrow := newTestSliding(t, c2, SlidingLimiterOptions{Limit: 1})
	srv.SetTime(start.Add(3 * time.Second))
	if res := allowSliding(t, narrow, "x"); res.Allowed || res.RetryAfterSeconds != 9 {
		t.Errorf("after lowering the limit: %+v", res)
	}
}

func TestSlidingLimiterFailurePolicies(t *testing.T) {
	srv, c := testClient(t)
	ctx := context.Background()
	closed := newTestSliding(t, c, SlidingLimiterOptions{Name: "test-failure"})
	explicit := newTestSliding(t, c, SlidingLimiterOptions{Name: "test-failure", FailurePolicy: FailClosed})
	open := newTestSliding(t, c, SlidingLimiterOptions{Name: "test-failure", FailurePolicy: FailOpen})
	closedMetric := metricsx.SlidingLimitDegraded.WithLabelValues("test-failure", "fail-closed")
	openMetric := metricsx.SlidingLimitDegraded.WithLabelValues("test-failure", "fail-open")
	cb, ob := testutil.ToFloat64(closedMetric), testutil.ToFloat64(openMetric)

	srv.SetError("LOADING Redis is loading the dataset in memory")
	for _, l := range []*SlidingLimiter{closed, explicit} {
		res, err := l.Allow(ctx, "user")
		if !errors.Is(err, ErrSlidingLimiterUnavailable) || res.Allowed || !res.Degraded || res.RetryAfterSeconds != 1 {
			t.Errorf("fail closed: %+v, %v", res, err)
		}
	}
	res, err := open.Allow(ctx, "user")
	if err != nil || !res.Allowed || !res.Degraded {
		t.Errorf("fail open: %+v, %v", res, err)
	}
	if got := testutil.ToFloat64(closedMetric) - cb; got != 2 {
		t.Errorf("fail-closed metric = %v, want 2", got)
	}
	if got := testutil.ToFloat64(openMetric) - ob; got != 1 {
		t.Errorf("fail-open metric = %v, want 1", got)
	}

	// Invalid input never fails open.
	for _, dims := range [][]string{nil, {""}, {"", ""}} {
		if res, err := open.Allow(ctx, dims...); err == nil || res.Allowed {
			t.Errorf("invalid dimensions %q: %+v, %v", dims, res, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if res, err := open.Allow(canceled, "user"); !errors.Is(err, context.Canceled) || res.Allowed {
		t.Errorf("canceled: %+v, %v", res, err)
	}

	srv.SetError("")
	if res := allowSliding(t, closed, "user"); !res.Allowed || res.Degraded {
		t.Errorf("after recovery: %+v", res)
	}

	// A key of the wrong type is a Redis error.
	if err := c.Set(ctx, closed.key([]string{"wrong"}), "x", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := closed.Allow(ctx, "wrong"); !errors.Is(err, ErrSlidingLimiterUnavailable) {
		t.Errorf("wrong type: %v", err)
	}

	var nilClient *redis.Client
	for _, rdb := range []redis.Scripter{nil, nilClient} {
		l := newTestSliding(t, rdb, SlidingLimiterOptions{})
		if _, err := l.Allow(ctx, "user"); !errors.Is(err, ErrSlidingLimiterUnavailable) {
			t.Errorf("nil client, fail closed: %v", err)
		}
		l = newTestSliding(t, rdb, SlidingLimiterOptions{FailurePolicy: FailOpen})
		if res := allowSliding(t, l, "user"); !res.Allowed || !res.Degraded {
			t.Errorf("nil client, fail open: %+v", res)
		}
	}
}

func TestSlidingLimiterTimeout(t *testing.T) {
	zlogtest.Discard(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	for _, honors := range []bool{true, false} {
		t.Run(fmt.Sprintf("context-timeout-%v", honors), func(t *testing.T) {
			c := redis.NewClient(&redis.Options{
				Addr: ln.Addr().String(), MaxRetries: -1,
				ContextTimeoutEnabled: honors,
				ReadTimeout:           2 * time.Second,
			})
			defer c.Close()
			for _, policy := range []LimitFailurePolicy{FailClosed, FailOpen} {
				l := newTestSliding(t, c, SlidingLimiterOptions{Timeout: 50 * time.Millisecond, FailurePolicy: policy})
				start := time.Now()
				res, err := l.Allow(context.Background(), "user")
				if elapsed := time.Since(start); elapsed > time.Second {
					t.Errorf("call took %v", elapsed)
				}
				if !res.Degraded || res.Allowed != (policy == FailOpen) {
					t.Errorf("%s: %+v, %v", policy, res, err)
				}
			}
		})
	}
}

func TestSlidingLimiterValidation(t *testing.T) {
	_, c := testClient(t)
	for _, opts := range []SlidingLimiterOptions{
		{Window: time.Second, Limit: 1},
		{Name: "a{b}", Window: time.Second, Limit: 1},
		{Name: "a", Limit: 1},
		{Name: "a", Window: time.Microsecond, Limit: 1},
		{Name: "a", Window: time.Second},
		{Name: "a", Window: time.Second, Limit: -1},
		{Name: "a", Window: time.Second, Limit: 1, Timeout: -1},
		{Name: "a", Window: time.Second, Limit: 1, FailurePolicy: "ignore"},
	} {
		if _, err := NewSlidingLimiter(c, opts); err == nil {
			t.Errorf("invalid options accepted: %+v", opts)
		}
	}
}

func TestSlidingLimiterConcurrentReplicas(t *testing.T) {
	run := func(t *testing.T, a, b *redis.Client) {
		ctx := context.Background()
		ns := fmt.Sprintf("sliding-test-%d", time.Now().UnixNano())
		opts := SlidingLimiterOptions{Name: "test-concurrent", Window: time.Minute, Limit: 10, Namespace: ns, Timeout: 2 * time.Second}
		limiters := []*SlidingLimiter{newTestSliding(t, a, opts), newTestSliding(t, b, opts)}
		key := limiters[0].key([]string{"tenant", "user"})
		t.Cleanup(func() { _ = a.Del(context.Background(), key).Err() })

		var allowed atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 40; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				res, err := limiters[i%2].Allow(ctx, "tenant", "user")
				if err != nil {
					t.Error(err)
					return
				}
				if res.Allowed {
					allowed.Add(1)
				} else if res.RetryAfterSeconds < 1 || res.RetryAfterSeconds > 60 {
					t.Errorf("retry = %d", res.RetryAfterSeconds)
				}
			}(i)
		}
		wg.Wait()
		if got := allowed.Load(); got != 10 {
			t.Fatalf("%d requests allowed, want 10", got)
		}
		if n := a.ZCard(ctx, key).Val(); n != 10 {
			t.Fatalf("%d entries, want 10", n)
		}
	}
	t.Run("miniredis", func(t *testing.T) {
		_, c := testClient(t)
		run(t, c, c)
	})
	t.Run("server", func(t *testing.T) {
		addr := os.Getenv("REDIS_TEST_ADDR")
		if addr == "" {
			t.Skip("REDIS_TEST_ADDR not set")
		}
		zlogtest.Discard(t)
		ctx := context.Background()
		a, err := Open(ctx, Target{Addr: addr}, Config{}, "sliding-a")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Close() })
		b, err := Open(ctx, Target{Addr: addr}, Config{}, "sliding-b")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close() })
		run(t, a, b)

		l := newTestSliding(t, a, SlidingLimiterOptions{
			Name: "test-server-time", Window: 300 * time.Millisecond, Limit: 1,
			Namespace: fmt.Sprintf("sliding-test-%d", time.Now().UnixNano()), Timeout: 2 * time.Second,
		})
		key := l.key([]string{"user"})
		t.Cleanup(func() { _ = a.Del(context.Background(), key).Err() })
		before, err := a.Time(ctx).Result()
		if err != nil {
			t.Fatal(err)
		}
		if !allowSliding(t, l, "user").Allowed {
			t.Fatal("first request refused")
		}
		after, err := a.Time(ctx).Result()
		if err != nil {
			t.Fatal(err)
		}
		entries := a.ZRangeWithScores(ctx, key, 0, -1).Val()
		if len(entries) != 1 {
			t.Fatalf("entries: %v", entries)
		}
		score := int64(entries[0].Score)
		if score < before.UnixMicro() || score > after.UnixMicro() {
			t.Errorf("score %d outside server time [%d, %d]", score, before.UnixMicro(), after.UnixMicro())
		}
		if res := allowSliding(t, l, "user"); res.Allowed || res.RetryAfterSeconds != 1 {
			t.Errorf("second request: %+v", res)
		}
		deadline := time.Now().Add(3 * time.Second)
		for {
			time.Sleep(50 * time.Millisecond)
			if allowSliding(t, l, "user").Allowed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("window did not slide")
			}
		}
	})
}

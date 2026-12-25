package redisx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func testClient(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	zlogtest.Discard(t)
	srv := miniredis.RunT(t)
	cli, err := Open(context.Background(), Target{Addr: srv.Addr()}, Config{}, "member")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cli.Close() })
	return srv, cli
}

func TestNamespace(t *testing.T) {
	_, cli := testClient(t)
	if Namespace(cli) != "member" {
		t.Fatalf("namespace %q", Namespace(cli))
	}
	if keyOf(cli, "lock", "settle:1") != "lock:member:settle:1" {
		t.Fatal(keyOf(cli, "lock", "settle:1"))
	}
	if keyOf(nil, "lock", "x") != "lock:x" {
		t.Fatal("nil client has no namespace")
	}
}

func TestWithLock(t *testing.T) {
	srv, cli := testClient(t)
	ctx := context.Background()
	// exclusive: the second caller is busy at once
	release := make(chan struct{})
	entered := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = WithLock(ctx, cli, "settle:1", 2*time.Second, func(ctx context.Context) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	if err := WithLock(ctx, cli, "settle:1", time.Second, func(context.Context) error { return nil }); !errors.Is(err, ErrLocked) {
		t.Fatalf("second holder: %v", err)
	}
	// another name is independent
	if err := WithLock(ctx, cli, "settle:2", time.Second, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	// Wait: gets it once the first releases
	go func() { time.Sleep(100 * time.Millisecond); close(release) }()
	if err := WithLock(ctx, cli, "settle:1", time.Second, func(context.Context) error { return nil }, Wait(2*time.Second)); err != nil {
		t.Fatalf("waiting caller: %v", err)
	}
	wg.Wait()
	if srv.Exists("lock:member:settle:1") {
		t.Fatal("lock not released")
	}
	// fn's error comes back; the lock is released anyway
	boom := errors.New("boom")
	if err := WithLock(ctx, cli, "settle:3", time.Second, func(context.Context) error { return boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if srv.Exists("lock:member:settle:3") {
		t.Fatal("lock not released after error")
	}
	// lost lock: the key disappears under the holder -> ctx cancelled, ErrLockLost
	var sawCancel atomic.Bool
	err := WithLock(ctx, cli, "settle:4", 3*time.Second, func(ctx context.Context) error {
		srv.Del("lock:member:settle:4")
		select {
		case <-ctx.Done():
			sawCancel.Store(true)
		case <-time.After(5 * time.Second):
		}
		return nil
	})
	if !errors.Is(err, ErrLockLost) || !sawCancel.Load() {
		t.Fatalf("lost lock: err=%v cancelled=%v", err, sawCancel.Load())
	}
	// no redis: refused
	if err := WithLock(ctx, nil, "x", time.Second, func(context.Context) error { return nil }); err == nil {
		t.Fatal("nil client accepted")
	}
}

type member struct {
	UID  int64  `json:"uid"`
	Name string `json:"name"`
}

var errNotFound = errors.New("not found")

func TestCache(t *testing.T) {
	srv, cli := testClient(t)
	ctx := context.Background()
	c := NewCache[member](cli, "member", time.Minute).Negative(errNotFound, 10*time.Second)
	var loads atomic.Int32
	load := func(ctx context.Context) (member, error) {
		loads.Add(1)
		time.Sleep(20 * time.Millisecond)
		return member{UID: 42, Name: "alice"}, nil
	}
	// stampede: 20 concurrent misses, one load
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := c.Get(ctx, "42", load)
			if err != nil || m.Name != "alice" {
				t.Errorf("get: %v %+v", err, m)
			}
		}()
	}
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("loads=%d, want 1", loads.Load())
	}
	if !srv.Exists("cache:member:member:42") {
		t.Fatal("not stored")
	}
	// hit
	if _, err := c.Get(ctx, "42", load); err != nil || loads.Load() != 1 {
		t.Fatalf("hit: err=%v loads=%d", err, loads.Load())
	}
	// Del then miss
	c.Del(ctx, "42")
	if _, err := c.Get(ctx, "42", load); err != nil || loads.Load() != 2 {
		t.Fatalf("after del: err=%v loads=%d", err, loads.Load())
	}
	// negative caching
	var nf atomic.Int32
	nfLoad := func(ctx context.Context) (member, error) { nf.Add(1); return member{}, errNotFound }
	for i := 0; i < 3; i++ {
		if _, err := c.Get(ctx, "404", nfLoad); !errors.Is(err, errNotFound) {
			t.Fatal(err)
		}
	}
	if nf.Load() != 1 {
		t.Fatalf("negative loads=%d", nf.Load())
	}
	// an error that is not the not-found is not cached
	var other atomic.Int32
	otherLoad := func(ctx context.Context) (member, error) { other.Add(1); return member{}, errors.New("db down") }
	for i := 0; i < 2; i++ {
		_, _ = c.Get(ctx, "500", otherLoad)
	}
	if other.Load() != 2 {
		t.Fatal("transient error was cached")
	}
	// Set
	if err := c.Set(ctx, "7", member{UID: 7, Name: "bob"}); err != nil {
		t.Fatal(err)
	}
	if m, _ := c.Get(ctx, "7", load); m.Name != "bob" {
		t.Fatal(m)
	}
	// redis down: read through
	srv.Close()
	before := loads.Load()
	if m, err := c.Get(ctx, "42", load); err != nil || m.Name != "alice" || loads.Load() != before+1 {
		t.Fatalf("read through: %v %+v loads=%d", err, m, loads.Load())
	}
	// nil client: plain loader
	n := NewCache[member](nil, "member", time.Minute)
	if m, err := n.Get(ctx, "1", load); err != nil || m.UID != 42 {
		t.Fatal(err)
	}
}

// quietly runs fn the way the framework runs a handler: a panic is recovered
// and the process lives on.
func quietly(fn func()) (panicked any) {
	defer func() { panicked = recover() }()
	fn()
	return nil
}

func TestLockIsGivenBackWhenFnPanics(t *testing.T) {
	srv, cli := testClient(t)
	if p := quietly(func() {
		_ = WithLock(context.Background(), cli, "settle:9", time.Second, func(context.Context) error { panic("in a settlement") })
	}); p != "in a settlement" {
		t.Fatalf("the panic goes on to the caller, got %v", p)
	}
	if srv.Exists("lock:member:settle:9") {
		t.Fatal("the lock is still held")
	}
	if err := WithLock(context.Background(), cli, "settle:9", time.Second, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("the next one: %v", err)
	}
}

// TestLockHolderCutOffFromRedisStops: replica A holds the lock and loses its
// route to Redis; B, which has one, gets the lock when A's has run out. By
// then A's work must have been told to stop, and A must not report success.
func TestLockHolderCutOffFromRedisStops(t *testing.T) {
	srv, b := testClient(t)
	var cut atomic.Bool
	var mu sync.Mutex
	var conns []net.Conn
	a := redis.NewClient(&redis.Options{Addr: srv.Addr(), ClientName: "member", MaxRetries: -1, Dialer: func(_ context.Context, network, addr string) (net.Conn, error) {
		if cut.Load() {
			return nil, errors.New("no route to redis")
		}
		c, err := net.Dial(network, addr)
		mu.Lock()
		conns = append(conns, c)
		mu.Unlock()
		return c, err
	}})
	t.Cleanup(func() { _ = a.Close() })

	const ttl = time.Second
	begun := time.Now()
	err := WithLock(context.Background(), a, "settle:77", ttl, func(ctx context.Context) error {
		cut.Store(true)
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		select {
		case <-ctx.Done():
			if since := time.Since(begun); since >= ttl {
				t.Errorf("told to stop after %s, the lock runs out after %s", since, ttl)
			}
			return errors.New("settlement rolled back")
		case <-time.After(3 * ttl):
			t.Error("the work went on without the lock")
			return nil
		}
	})
	if !errors.Is(err, ErrLockLost) || !strings.Contains(err.Error(), "settlement rolled back") {
		t.Fatalf("A's result: %v", err)
	}
	srv.FastForward(ttl)
	if err := WithLock(context.Background(), b, "settle:77", ttl, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("B: %v", err)
	}
}

func TestCacheLoaderPanicBlocksNobody(t *testing.T) {
	_, cli := testClient(t)
	for name, rdb := range map[string]*redis.Client{"redis": cli, "no redis": nil} {
		t.Run(name, func(t *testing.T) {
			zlogtest.Discard(t)
			c := NewCache[member](rdb, "member", time.Minute)
			loading, waiting := make(chan struct{}), make(chan error, 1)
			go func() {
				<-loading
				_, err := c.Get(context.Background(), "42", func(context.Context) (member, error) { return member{UID: 42}, nil })
				waiting <- err
			}()
			if p := quietly(func() {
				_, _ = c.Get(context.Background(), "42", func(context.Context) (member, error) {
					close(loading)
					time.Sleep(100 * time.Millisecond) // the other one is waiting for this result
					panic("nil map in the loader")
				})
			}); p == nil {
				t.Fatal("the panic goes on to the caller")
			}
			select {
			case err := <-waiting:
				if err != nil && !errors.Is(err, ErrLoaderPanicked) {
					t.Fatalf("the one that waited: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("the one that waited is blocked for good")
			}
			if m, err := c.Get(context.Background(), "42", func(context.Context) (member, error) { return member{UID: 42}, nil }); err != nil || m.UID != 42 {
				t.Fatalf("the next one: %+v %v", m, err)
			}
		})
	}
}

// TestCacheWaitersOutliveTheLoader: the request that loads is cancelled. The
// others were only waiting for its result; one of them loads instead, and one
// whose own deadline comes first leaves at that deadline.
func TestCacheWaitersOutliveTheLoader(t *testing.T) {
	_, cli := testClient(t)
	c := NewCache[member](cli, "member", time.Minute)
	first, cancelFirst := context.WithCancel(context.Background())
	started := make(chan struct{})
	go func() {
		_, _ = c.Get(first, "7", func(ctx context.Context) (member, error) {
			close(started)
			<-ctx.Done()
			return member{}, ctx.Err()
		})
	}()
	<-started
	var loads atomic.Int32
	load := func(context.Context) (member, error) {
		loads.Add(1)
		time.Sleep(20 * time.Millisecond)
		return member{UID: 7}, nil
	}

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	begun := time.Now()
	if _, err := c.Get(short, "7", load); !errors.Is(err, context.DeadlineExceeded) || time.Since(begun) > time.Second {
		t.Fatalf("a waiter leaves at its own deadline: %v after %s", err, time.Since(begun))
	}
	errs := make(chan error, 5)
	for i := 0; i < cap(errs); i++ {
		go func() {
			m, err := c.Get(context.Background(), "7", load)
			if err == nil && m.UID != 7 {
				err = fmt.Errorf("wrong value %+v", m)
			}
			errs <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	cancelFirst()
	for i := 0; i < cap(errs); i++ {
		if err := <-errs; err != nil {
			t.Errorf("a waiter got the first one's cancellation: %v", err)
		}
	}
	if n := loads.Load(); n != 1 {
		t.Errorf("one of them loads for all: %d loads", n)
	}
}

// TestCommandsEndWithTheirContext: a server that accepts connections and
// answers nothing. go-redis ignores the deadline of a command's ctx unless
// told otherwise, and retries for forty seconds.
func TestCommandsEndWithTheirContext(t *testing.T) {
	srv, _ := testClient(t)
	cli, err := Open(context.Background(), Target{Addr: srv.Addr()}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = silent.Close() })
	opts := *cli.Options()
	opts.Addr, opts.Dialer = silent.Addr().String(), nil
	hung := redis.NewClient(&opts)
	t.Cleanup(func() { _ = hung.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	begun := time.Now()
	if err := hung.Get(ctx, "k").Err(); err == nil || time.Since(begun) > 2*time.Second {
		t.Fatalf("err=%v after %s", err, time.Since(begun))
	}
}

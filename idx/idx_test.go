package idx

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestUniqueOrderedAndSafe(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(InstanceEnv, "7")
	g, err := New(context.Background(), nil, "bet", Config{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const n = 100000
	var mu sync.Mutex
	seen := make(map[int64]struct{}, n)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			last := int64(0)
			for i := 0; i < n/8; i++ {
				id := g.Next()
				if id <= last {
					t.Errorf("not increasing: %d after %d", id, last)
				}
				if id > MaxID {
					t.Errorf("id %d exceeds 2^53-1", id)
				}
				last = id
				mu.Lock()
				seen[id] = struct{}{}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("%d unique of %d", len(seen), n)
	}
	id := g.Next()
	if Instance(id, 0) != 7 || g.Instance() != 7 {
		t.Fatalf("instance %d", Instance(id, 0))
	}
	if d := time.Since(Time(id)); d < 0 || d > time.Second {
		t.Fatalf("time %s", d)
	}
	if MaxID != 9007199254740991 {
		t.Fatal("MaxID is not Number.MAX_SAFE_INTEGER")
	}
}

func TestSplit(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(InstanceEnv, "5")
	g, err := New(context.Background(), nil, "bet", Config{InstanceBits: 3}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if g.maxInstance() != 7 || g.maxSeq() != 511 {
		t.Fatalf("3+9 split: %d %d", g.maxInstance(), g.maxSeq())
	}
	if Instance(g.Next(), 3) != 5 {
		t.Fatal("instance decode with 3 bits")
	}
	t.Setenv(InstanceEnv, "9")
	if _, err := New(context.Background(), nil, "bet", Config{InstanceBits: 3}, Options{}); err == nil {
		t.Fatal("instance 9 does not fit 3 bits")
	}
	if _, err := New(context.Background(), nil, "bet", Config{InstanceBits: 11}, Options{}); err == nil {
		t.Fatal("11 instance bits accepted")
	}
}

func TestNoInstanceInDeployment(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(InstanceEnv, "")
	g, err := New(context.Background(), nil, "bet", Config{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		r := recover()
		if e, ok := r.(error); !ok || !errors.Is(e, ErrNoInstance) {
			t.Fatalf("want ErrNoInstance panic, got %v", r)
		}
	}()
	g.Next()
	t.Fatal("Next without an instance number produced an id")
}

func TestLocalFallback(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(InstanceEnv, "")
	g, err := New(context.Background(), nil, "bet", Config{}, Options{Local: true})
	if err != nil {
		t.Fatal(err)
	}
	if g.Next() <= 0 {
		t.Fatal("no id")
	}
}

// server is a Redis of its own for a test, with a short settling time.
func server(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	zlogtest.Discard(t)
	settleFor = 30 * time.Millisecond
	t.Cleanup(func() { settleFor = settle })
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return srv, rdb
}

func generator(t *testing.T, rdb *redis.Client) *Generator {
	t.Helper()
	g, err := New(context.Background(), rdb, "bet", Config{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { g.Close() })
	return g
}

func TestLease(t *testing.T) {
	srv, rdb := server(t)
	ctx := context.Background()
	a, err := New(ctx, rdb, "bet", Config{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(ctx, rdb, "bet", Config{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if a.Instance() != 0 || b.Instance() != 1 {
		t.Fatalf("first free numbers: %d %d", a.Instance(), b.Instance())
	}
	c, _ := New(ctx, rdb, "wallet", Config{}, Options{})
	if c.Instance() != 0 {
		t.Fatal("another service has its own numbers")
	}
	seen := map[int64]bool{}
	for i := 0; i < 10000; i++ {
		for _, g := range []*Generator{a, b} {
			id := g.Next()
			if seen[id] {
				t.Fatal("collision")
			}
			seen[id] = true
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if srv.Exists("idx:bet:0") {
		t.Fatal("lease not released")
	}
	d, _ := New(ctx, rdb, "bet", Config{}, Options{})
	if d.Instance() != 0 {
		t.Fatalf("freed number not reused: %d", d.Instance())
	}
	// all numbers taken: a clear error
	var gens []*Generator
	for i := 0; i < 30; i++ {
		g, err := New(ctx, rdb, "bet", Config{}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		gens = append(gens, g)
	}
	if _, err := New(ctx, rdb, "bet", Config{}, Options{}); err == nil {
		t.Fatal("33rd replica got a number")
	}
	for _, g := range append(gens, b, c, d) {
		g.Close()
	}
}

// apart asks both generators in turn and fails on the first id both made.
func apart(t *testing.T, a, b *Generator) {
	t.Helper()
	seen := map[int64]bool{}
	for i := 0; i < 20000; i++ {
		seen[a.Next()] = true
		if id := b.Next(); seen[id] {
			t.Fatalf("both made %d (instances %d and %d)", id, a.Instance(), b.Instance())
		}
	}
}

// TestRedisLosesItsData: the leases are gone (a restart, a failover), the
// replicas that held them do not know yet, and a new replica starts.
func TestRedisLosesItsData(t *testing.T) {
	srv, rdb := server(t)
	survivor := generator(t, rdb)
	srv.FlushAll()
	settleFor = 300 * time.Millisecond
	started := make(chan *Generator)
	go func() { started <- generator(t, rdb) }()
	for !srv.Exists("idx:bet:0") { // the new replica claims the number that looks free
		time.Sleep(time.Millisecond)
	}
	if err := survivor.renew(); err != nil { // the survivor's next renewal
		t.Fatal(err)
	}
	fresh := <-started
	if survivor.Instance() != 0 || fresh.Instance() != 1 {
		t.Fatalf("the number stays with the one that uses it: survivor %d, new %d", survivor.Instance(), fresh.Instance())
	}
	apart(t, survivor, fresh)
}

// TestNumberGivenBack: the next holder starts at once and after the last id
// made with the number, also when its clock is behind the last holder's.
func TestNumberGivenBack(t *testing.T) {
	srv, rdb := server(t)
	a := generator(t, rdb)
	settleFor = time.Hour // a number that was given back has nothing to wait for
	a.Next()
	a.mu.Lock()
	a.lastMs += 40 // a's clock was 40 ms ahead
	a.mu.Unlock()
	last := a.Next()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("closing again: %v", err)
	}
	if _, err := a.NextContext(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("an id after Close: %v", err)
	}
	b := generator(t, rdb)
	if b.Instance() != 0 {
		t.Fatalf("instance %d", b.Instance())
	}
	if id := b.Next(); id <= last {
		t.Fatalf("%d is not after %d", id, last)
	}
	if srv.Exists("idx:bet:0:released") {
		t.Fatal("the note stays although the number is in use")
	}

	// given back by a machine whose clock was an hour ahead: not that number
	b.mu.Lock()
	b.lastMs += time.Hour.Milliseconds()
	b.mu.Unlock()
	b.Close()
	settleFor = 0
	if c := generator(t, rdb); c.Instance() != 1 {
		t.Fatalf("instance %d", c.Instance())
	}
}

// TestLeaseNotCertain: Redis has been out of reach for so long that the key
// may have run out there. No ids until a renewal gets through.
func TestLeaseNotCertain(t *testing.T) {
	srv, rdb := server(t)
	g := generator(t, rdb)
	g.Next()
	ago := func(d time.Duration) {
		g.mu.Lock()
		g.renewed = time.Now().Add(-d)
		g.mu.Unlock()
	}
	ago(leaseTTL - leaseMargin - time.Second)
	g.Next()
	ago(leaseTTL - leaseMargin)
	if _, err := g.NextContext(context.Background()); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("want ErrLeaseLost, got %v", err)
	}
	srv.SetError("LOADING Redis is loading the dataset in memory")
	if err := g.renew(); err == nil {
		t.Fatal("renewed without redis")
	}
	srv.SetError("")
	if err := g.renew(); err != nil {
		t.Fatal(err)
	}
	g.Next()

	// The key ran out and another replica has the number by now.
	srv.Set("idx:bet:0", "other-host/its-token")
	if err := g.renew(); err != nil {
		t.Fatal(err)
	}
	if g.Instance() != 1 {
		t.Fatalf("moved to %d", g.Instance())
	}
	g.Next()
}

func TestClockSteppedBack(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(InstanceEnv, "7")
	g, err := New(context.Background(), nil, "bet", Config{}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	g.Next()
	g.lastMs += 30
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	if _, err := g.NextContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the wait ends with the ctx: %v", err)
	}
	before := g.lastMs
	if id := g.Next(); id>>lowBits < before {
		t.Fatal("made an id in a millisecond that was used before")
	}
	g.lastMs += time.Hour.Milliseconds()
	begun := time.Now()
	if _, err := g.NextContext(context.Background()); !errors.Is(err, ErrClockBack) || time.Since(begun) > time.Second {
		t.Fatalf("an hour is not waited out: %v after %s", err, time.Since(begun))
	}
}

func TestEpoch(t *testing.T) {
	if Epoch.UnixMilli() != epochMs || Epoch.Format(time.RFC3339) != "2026-01-01T00:00:00Z" {
		t.Fatalf("epoch %s", Epoch)
	}
}

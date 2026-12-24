package lease

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const ttl = time.Second

func client(t *testing.T, mr *miniredis.Miniredis, dial func(context.Context, string, string) (net.Conn, error)) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), Dialer: dial, MaxRetries: -1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestOneHolderAtATime(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := client(t, mr, nil)
	ctx := context.Background()
	a, err := Take(ctx, rdb, "k", "a", ttl, nil)
	if err != nil || a == nil {
		t.Fatal(a, err)
	}
	if b, err := Take(ctx, rdb, "k", "b", ttl, nil); err != nil || b != nil {
		t.Fatalf("held by a: %v %v", b, err)
	}
	// the answer to the first attempt was lost and go-redis asks again
	again, err := Take(ctx, rdb, "k", "a", ttl, nil)
	if err != nil || again == nil {
		t.Fatalf("our own key is ours: %v %v", again, err)
	}
	again.end(nil)
	if err := a.Release(ctx); err != nil || a.Lost() != nil || mr.Exists("k") {
		t.Fatalf("released: err=%v lost=%v exists=%v", err, a.Lost(), mr.Exists("k"))
	}
	if err := a.Release(ctx); err != nil {
		t.Fatalf("a second release: %v", err)
	}
	b, err := Take(ctx, rdb, "k", "b", ttl, nil)
	if err != nil || b == nil {
		t.Fatal(b, err)
	}
	if err := a.Release(ctx); err != nil || !mr.Exists("k") {
		t.Fatal("a released the lease of b")
	}
	if err := b.Finish(ctx, "done", time.Hour); err != nil {
		t.Fatal(err)
	}
	if v, _ := mr.Get("k"); v != "done" || mr.TTL("k") != time.Hour {
		t.Fatalf("finished: %q for %s", v, mr.TTL("k"))
	}
}

func TestRenewedWhileHeldAndLostWhenTaken(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := client(t, mr, nil)
	why := make(chan error, 1)
	l, err := Take(context.Background(), rdb, "k", "a", ttl, func(e error) { why <- e })
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ { // four times the ttl of server time, in steps the renewal keeps up with
		time.Sleep(ttl/3 + 50*time.Millisecond)
		mr.FastForward(ttl / 2)
		if !mr.Exists("k") {
			t.Fatal("not renewed")
		}
	}
	mr.Set("k", "b")
	select {
	case e := <-why:
		if !errors.Is(e, ErrGone) || !errors.Is(l.Lost(), ErrGone) {
			t.Fatalf("lost: %v / %v", e, l.Lost())
		}
	case <-time.After(ttl):
		t.Fatal("nobody noticed that the key was taken")
	}
	if _ = l.Release(context.Background()); mr.Exists("k") == false {
		t.Fatal("released the key of the new holder")
	}
}

// TestLostWhenRedisIsOutOfReach: the holder is cut off, another process is
// not. The holder has to stop before the key runs out for the other one.
func TestLostWhenRedisIsOutOfReach(t *testing.T) {
	for name, hang := range map[string]bool{"refused": false, "hanging": true} {
		t.Run(name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			var cut atomic.Bool
			var conns []net.Conn
			rdb := client(t, mr, func(ctx context.Context, network, addr string) (net.Conn, error) {
				if cut.Load() {
					if hang {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, errors.New("no route to redis")
				}
				c, err := net.Dial(network, addr)
				conns = append(conns, c)
				return c, err
			})
			why := make(chan error, 1)
			start := time.Now()
			if _, err := Take(context.Background(), rdb, "k", "a", ttl, func(e error) { why <- e }); err != nil {
				t.Fatal(err)
			}
			cut.Store(true)
			for _, c := range conns {
				_ = c.Close()
			}
			select {
			case e := <-why:
				if took := time.Since(start); !errors.Is(e, ErrUnreachable) || took >= ttl {
					t.Fatalf("lost after %s of a ttl of %s: %v", took, ttl, e)
				}
			case <-time.After(3 * ttl):
				t.Fatal("the holder still believes it has the key, which ran out long ago")
			}
		})
	}
}

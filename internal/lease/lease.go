// Package lease holds a key in Redis on behalf of this process: taken only
// when nobody has it, renewed for as long as the holder wants it, and gone by
// itself soon after the process has died.
//
// What it adds to SET NX and a ticker is that the holder learns when it can
// no longer be sure of the key. Redis saying that the key is gone or somebody
// else's is one way to lose it; the other is Redis not answering this process
// for so long that the key may have run out over there and been taken by a
// process that does get through. A holder that only watches for the first
// carries on beside a second one.
//
// redisx.WithLock, the lock of a scheduled job (jobx), the mark of a request
// that is being handled (kitexx idempotency) and of a callback (webhookx) are
// all this.
package lease

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Why a lease was lost.
var (
	ErrGone        = errors.New("the key is gone or held by someone else")
	ErrUnreachable = errors.New("redis has not answered for as long as the key lives")
)

var (
	// take answers yes as well when the key already holds our value: go-redis
	// sends a command again when the connection broke before the answer, and
	// the first attempt may have been the one that took the key.
	take = redis.NewScript(`
if redis.call("set", KEYS[1], ARGV[1], "nx", "px", ARGV[2]) then return 1 end
if redis.call("get", KEYS[1]) == ARGV[1] then redis.call("pexpire", KEYS[1], ARGV[2]) return 1 end
return 0`)
	extend  = redis.NewScript(`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("pexpire", KEYS[1], ARGV[2]) end return 0`)
	release = redis.NewScript(`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) end return 0`)
)

// Lease is a key this process holds.
type Lease struct {
	rdb        redis.Cmdable
	key, value string
	ttl        time.Duration
	onLost     func(error)
	stop       chan struct{}

	mu    sync.Mutex
	ended bool // released, finished or lost
	lost  error
	// watchdog ends the lease when no renewal has got through for almost the
	// ttl. A timer of its own, because a renewal can hang for longer than that.
	watchdog *time.Timer
}

// Take takes key if nobody holds it and keeps it until Release, Finish or
// the end of the process; nil without an error when somebody else has it.
// value has to be unique to this holder. onLost (may be nil) is called once,
// from another goroutine, when the lease is lost while it is held.
func Take(ctx context.Context, rdb redis.Cmdable, key, value string, ttl time.Duration, onLost func(error)) (*Lease, error) {
	sent := time.Now()
	n, err := take.Run(ctx, rdb, []string{key}, value, ttl.Milliseconds()).Int()
	if err != nil || n == 0 {
		return nil, err
	}
	l := &Lease{rdb: rdb, key: key, value: value, ttl: ttl, onLost: onLost, stop: make(chan struct{})}
	l.mu.Lock()
	l.watchdog = time.AfterFunc(l.sureFor(sent), func() { l.fail(ErrUnreachable) })
	l.mu.Unlock()
	go l.keep()
	return l, nil
}

// sureFor is how long the key certainly lives, counted from now, when the
// command that set its ttl was sent at sent. A tenth is kept back, for the
// holder to stop before another one starts.
func (l *Lease) sureFor(sent time.Time) time.Duration {
	return l.ttl - l.ttl/10 - time.Since(sent)
}

func (l *Lease) keep() {
	t := time.NewTimer(l.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
		}
		sent := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), l.ttl/3)
		n, err := extend.Run(ctx, l.rdb, []string{l.key}, l.value, l.ttl.Milliseconds()).Int()
		cancel()
		switch {
		case err != nil:
			t.Reset(l.ttl / 10) // again soon; the watchdog says when it has been too long
		case n == 0:
			l.fail(ErrGone)
			return
		default:
			l.mu.Lock()
			if !l.ended {
				l.watchdog.Reset(l.sureFor(sent))
			}
			l.mu.Unlock()
			t.Reset(l.ttl / 3)
		}
	}
}

// end stops the renewal; false when it had ended before.
func (l *Lease) end(why error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ended {
		return false
	}
	l.ended, l.lost = true, why
	l.watchdog.Stop()
	close(l.stop)
	return true
}

func (l *Lease) fail(why error) {
	if l.end(why) && l.onLost != nil {
		l.onLost(why)
	}
}

// Lost is ErrGone or ErrUnreachable when the lease was lost while it was
// held, nil while it is held and after it was given back.
func (l *Lease) Lost() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lost
}

// Release gives the key back. Only this holder's own: a key that moved on to
// somebody else stays. Safe to call more than once. Like Finish it is not
// kept from its work by a ctx that has ended, and does not wait long for a
// Redis that does not answer: the key runs out by itself.
func (l *Lease) Release(ctx context.Context) error {
	l.end(nil)
	ctx, cancel := closing(ctx)
	defer cancel()
	return release.Run(ctx, l.rdb, []string{l.key}, l.value).Err()
}

// Finish ends the lease by leaving value in the key for ttl, whoever holds it
// by now: what the lease was taken for is done, and that stays true.
func (l *Lease) Finish(ctx context.Context, value any, ttl time.Duration) error {
	l.end(nil)
	ctx, cancel := closing(ctx)
	defer cancel()
	return l.rdb.Set(ctx, l.key, value, ttl).Err()
}

func closing(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
}

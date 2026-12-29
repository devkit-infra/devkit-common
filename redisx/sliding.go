package redisx

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// LimitFailurePolicy is what a SlidingLimiter does when Redis fails.
type LimitFailurePolicy string

const (
	// FailClosed refuses the request when Redis fails. It is the default.
	FailClosed LimitFailurePolicy = "fail-closed"
	// FailOpen lets the request through when Redis fails.
	FailOpen LimitFailurePolicy = "fail-open"
)

// ErrSlidingLimiterUnavailable is wrapped by the error of a fail-closed
// limiter when Redis fails.
var ErrSlidingLimiterUnavailable = errors.New("redisx: sliding limiter unavailable")

const (
	defaultSlidingTimeout = 150 * time.Millisecond
	slidingMaxPending     = 64
)

// SlidingLimiterOptions configures a SlidingLimiter. Every replica of a
// service shares the counts of the limiter with the same Name and must use
// the same Window and Limit.
type SlidingLimiterOptions struct {
	// Name identifies the limiter within the service, for example "login":
	// letters, digits, "_", "." and "-", at most 64 characters. It is a
	// metrics label, so use a fixed name, never a user or resource id.
	Name string
	// Window is the length of the sliding window, at least 1ms.
	Window time.Duration
	// Limit is how many requests one key may make in any Window. Required.
	Limit int
	// FailurePolicy is FailClosed (default) or FailOpen.
	FailurePolicy LimitFailurePolicy
	// Timeout bounds one Redis call. Default 150ms.
	Timeout time.Duration
	// Namespace separates services. Default: the service name of the client.
	Namespace string
}

// SlidingLimitResult is the decision for one request.
type SlidingLimitResult struct {
	Allowed bool
	// Limit is the configured number of requests per window.
	Limit int
	// Remaining is how many more requests the key may make now. It is 0
	// when Degraded, because the quota is unknown.
	Remaining int
	// RetryAfterSeconds is the time, rounded up, until a refused request can
	// be tried again. It is 0 when the request is allowed.
	RetryAfterSeconds int
	// Degraded reports that Redis failed and FailurePolicy decided.
	Degraded bool
}

// SlidingLimiter is a sliding window log in Redis: one sorted set per key,
// updated atomically by a Lua script using the Redis server's time. It is
// safe for concurrent use.
type SlidingLimiter struct {
	rdb            redis.Scripter
	opts           SlidingLimiterOptions
	namespace      string
	pending        chan struct{} // nil when the client itself honors context deadlines
	warned         atomic.Int64
	rejectedWarned atomic.Int64
}

// Name returns the configured name of the limiter.
func (l *SlidingLimiter) Name() string { return l.opts.Name }

// AllowRejectionLog reports whether a rejected request should be logged.
// It allows one log per limiter every ten seconds; every rejection is still
// counted in the metrics.
func (l *SlidingLimiter) AllowRejectionLog() bool {
	now := time.Now().UnixNano()
	last := l.rejectedWarned.Load()
	if last != 0 && now-last < int64(10*time.Second) {
		return false
	}
	return l.rejectedWarned.CompareAndSwap(last, now)
}

// KEYS[1]: the sorted set of one dimension key.
// ARGV: 1 window in microseconds, 2 limit, 3 unique member.
var slidingScript = redis.NewScript(`
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'zset' then
  return redis.error_reply('sliding limiter: unexpected key type')
end
local function num(n)
  return string.format('%.0f', n)
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', num(now - window))
local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
  -- The entry that must expire before one more request fits.
  local entry = redis.call('ZRANGE', KEYS[1], count - limit, count - limit, 'WITHSCORES')
  local wait = tonumber(entry[2]) + window - now
  local seconds = math.ceil(wait / 1000000)
  if seconds < 1 then
    seconds = 1
  end
  return {0, 0, seconds}
end

redis.call('ZADD', KEYS[1], num(now), ARGV[3])
local ttl = math.ceil(window / 1000) + 1
local existing = redis.call('PTTL', KEYS[1])
if existing > ttl then
  ttl = existing
end
redis.call('PEXPIRE', KEYS[1], num(ttl))
return {1, limit - count - 1, 0}
`)

// NewSlidingLimiter creates a limiter. rdb may be a *redis.Client, a
// *redis.ClusterClient or another redis.Scripter. A nil client is treated as
// unavailable Redis on every call, according to FailurePolicy.
func NewSlidingLimiter(rdb redis.Scripter, opts SlidingLimiterOptions) (*SlidingLimiter, error) {
	if !statName.MatchString(opts.Name) {
		return nil, fmt.Errorf("redisx: SlidingLimiter name %q: letters, digits, _, . and -, at most 64 characters", opts.Name)
	}
	if opts.Window < time.Millisecond {
		return nil, errors.New("redisx: SlidingLimiter window must be at least 1ms")
	}
	if opts.Limit <= 0 || int64(opts.Limit) > 1<<31-1 {
		return nil, errors.New("redisx: SlidingLimiter limit must be between 1 and 2147483647")
	}
	if opts.Timeout < 0 {
		return nil, errors.New("redisx: SlidingLimiter timeout must not be negative")
	}
	switch opts.FailurePolicy {
	case "":
		opts.FailurePolicy = FailClosed
	case FailClosed, FailOpen:
	default:
		return nil, fmt.Errorf("redisx: SlidingLimiter failure policy %q: want fail-closed or fail-open", opts.FailurePolicy)
	}
	if opts.Timeout == 0 {
		opts.Timeout = defaultSlidingTimeout
	}
	if rdb != nil {
		v := reflect.ValueOf(rdb)
		switch v.Kind() {
		case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface, reflect.Func:
			if v.IsNil() {
				rdb = nil
			}
		}
	}
	l := &SlidingLimiter{rdb: rdb, opts: opts, namespace: opts.Namespace}
	if rdb == nil {
		return l, nil
	}
	var ns string
	honors := false
	switch c := rdb.(type) {
	case *redis.Client:
		o := c.Options()
		ns, honors = o.ClientName, o.ContextTimeoutEnabled
	case *redis.ClusterClient:
		o := c.Options()
		ns, honors = o.ClientName, o.ContextTimeoutEnabled
	case *redis.Ring:
		o := c.Options()
		ns, honors = o.ClientName, o.ContextTimeoutEnabled
	}
	if l.namespace == "" {
		l.namespace = ns
	}
	if !honors {
		l.pending = make(chan struct{}, slidingMaxPending)
	}
	return l, nil
}

func writeSlidingPart(w io.Writer, s string) {
	_, _ = io.WriteString(w, strconv.Itoa(len(s)))
	_, _ = io.WriteString(w, ":")
	_, _ = io.WriteString(w, s)
}

// key hashes the service, limiter and dimensions into one cluster hash tag.
// Length prefixes keep different combinations of dimensions apart, and the
// hash keeps account names and other personal data out of Redis key names.
func (l *SlidingLimiter) key(dimensions []string) string {
	h := sha256.New()
	writeSlidingPart(h, l.namespace)
	writeSlidingPart(h, l.opts.Name)
	for _, d := range dimensions {
		writeSlidingPart(h, d)
	}
	return "sliding:{" + hex.EncodeToString(h.Sum(nil)) + "}"
}

// Allow records one request for the combination of dimensions, for example
// Allow(ctx, tenantID, uid), Allow(ctx, account) or Allow(ctx, resourceID).
//
// A request over the limit returns Allowed false and a nil error. Invalid
// dimensions always return an error. When Redis fails, FailClosed returns an
// error wrapping ErrSlidingLimiterUnavailable; FailOpen returns Allowed and
// Degraded true with a nil error. A caller whose context is canceled or
// reaches its deadline gets that context's error under either policy; this is
// not counted as Redis degradation.
func (l *SlidingLimiter) Allow(ctx context.Context, dimensions ...string) (SlidingLimitResult, error) {
	res := SlidingLimitResult{Limit: l.opts.Limit}
	nonEmpty := false
	for _, d := range dimensions {
		if d != "" {
			nonEmpty = true
			break
		}
	}
	if !nonEmpty {
		return res, errors.New("redisx: SlidingLimiter needs at least one non-empty dimension")
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return res, fmt.Errorf("redisx: sliding limiter %s: %w", l.opts.Name, err)
	}
	window := l.opts.Window.Microseconds()
	if l.opts.Window%time.Microsecond != 0 {
		window++
	}
	vals, err := l.run(ctx, l.key(dimensions),
		strconv.FormatInt(window, 10),
		strconv.Itoa(l.opts.Limit),
		hex.EncodeToString(raw[:]))
	if err == nil && (len(vals) != 3 || (vals[0] != 0 && vals[0] != 1)) {
		err = fmt.Errorf("unexpected reply %v", vals)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return res, ctxErr
	}
	if err != nil {
		return l.degrade(ctx, err), l.degradedError(err)
	}
	res.Allowed = vals[0] == 1
	res.Remaining = int(vals[1])
	res.RetryAfterSeconds = int(vals[2])
	if !res.Allowed {
		metricsx.RecordSlidingLimitRejected(l.opts.Name)
	}
	return res, nil
}

func (l *SlidingLimiter) degrade(ctx context.Context, err error) SlidingLimitResult {
	open := l.opts.FailurePolicy == FailOpen
	metricsx.RecordSlidingLimitDegraded(l.opts.Name, open)
	now := time.Now().UnixNano()
	last := l.warned.Load()
	if (last == 0 || now-last >= int64(time.Minute)) && l.warned.CompareAndSwap(last, now) {
		zlog.Ctx(ctx).Warn("sliding limiter unavailable",
			zlog.Str("limiter", l.opts.Name),
			zlog.Str("policy", string(l.opts.FailurePolicy)),
			zlog.Err(err))
	}
	res := SlidingLimitResult{Limit: l.opts.Limit, Degraded: true, Allowed: open}
	if !open {
		res.RetryAfterSeconds = 1
	}
	return res
}

func (l *SlidingLimiter) degradedError(err error) error {
	if l.opts.FailurePolicy == FailOpen {
		return nil
	}
	return fmt.Errorf("%w: %s: %w", ErrSlidingLimiterUnavailable, l.opts.Name, err)
}

func (l *SlidingLimiter) run(ctx context.Context, key string, args ...any) ([]int64, error) {
	if l.rdb == nil {
		return nil, errors.New("no redis client")
	}
	rctx, cancel := context.WithTimeout(ctx, l.opts.Timeout)
	defer cancel()
	call := func() ([]int64, error) {
		return slidingScript.Run(rctx, l.rdb, []string{key}, args...).Int64Slice()
	}
	if l.pending == nil {
		return call()
	}
	// A client that ignores context deadlines must not hold the request or
	// create an unbounded number of goroutines.
	select {
	case l.pending <- struct{}{}:
	default:
		return nil, errors.New("too many pending redis calls")
	}
	type outcome struct {
		vals []int64
		err  error
	}
	ch := make(chan outcome, 1)
	go func() {
		defer func() { <-l.pending }()
		vals, err := call()
		ch <- outcome{vals, err}
	}()
	select {
	case out := <-ch:
		return out.vals, out.err
	case <-rctx.Done():
		return nil, rctx.Err()
	}
}

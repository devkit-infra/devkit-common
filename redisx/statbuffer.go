package redisx

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/internal/lease"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// StatBatch is an immutable set of increments. ID stays the same on every
// retry, so the sink can persist the batch only once.
type StatBatch struct {
	ID string
	// Buffer is the namespaced name of the buffer that produced the batch.
	Buffer string
	Values map[string]int64
}

// StatSink persists a batch. It returns nil only after the batch is durably
// stored. It must be idempotent by batch.ID: a batch is delivered again when
// the process stops or the acknowledgement fails after persistence.
type StatSink func(ctx context.Context, batch StatBatch) error

// StatBufferOptions configures a StatBuffer. Zero values take the defaults.
type StatBufferOptions struct {
	// Name identifies the buffer within the service: letters, digits, "_",
	// "." and "-", at most 64 characters. Every replica of the service shares
	// the buffer of the same name.
	Name string
	// FlushInterval is how often increments are flushed. Default 5s.
	FlushInterval time.Duration
	// Threshold flushes when this many increments have been aggregated.
	// Default 1000.
	Threshold int64
	// FieldThreshold flushes early when the active buffer has this many
	// distinct keys. Default 1000. It triggers a flush; it does not drop or
	// reject increments.
	FieldThreshold int
	// FlushTimeout bounds one background flush. Default 10s. After a large
	// batch fails, retries double this timeout, up to eight times the value.
	FlushTimeout time.Duration
}

const (
	defaultStatInterval       = 5 * time.Second
	defaultStatThreshold      = 1000
	defaultStatFieldThreshold = 1000
	defaultStatTimeout        = 10 * time.Second
	defaultStatCleanupEvery   = time.Hour
	defaultStatCleanupFirst   = time.Minute
)

// ErrStatBufferClosed is returned by Add and Flush after Close.
var ErrStatBufferClosed = errors.New("redisx: stat buffer is closed")

var statName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// All keys of one buffer share a hash tag, so the scripts work on a cluster.
// KEYS: 1 active hash, 2 active count, 3 pending hash, 4 pending batch id.
var statCheckTypes = `
local function check(key, want)
  local t = redis.call('TYPE', key).ok
  if t ~= 'none' and t ~= want then
    return false
  end
  return true
end
if not check(KEYS[1], 'hash') or not check(KEYS[2], 'string') or
   not check(KEYS[3], 'hash') or not check(KEYS[4], 'string') then
  return redis.error_reply('stat buffer: unexpected key type')
end
`

var statAdd = redis.NewScript(statCheckTypes + `
redis.call('HINCRBY', KEYS[1], ARGV[1], ARGV[2])
return {redis.call('INCR', KEYS[2]), redis.call('HLEN', KEYS[1])}
`)

// An existing pending batch is returned unchanged, with its original id.
// KEYS[5] is the lease; ARGV[2] its owner.
var statExtract = redis.NewScript(statCheckTypes + `
if ARGV[2] and redis.call('GET', KEYS[5]) ~= ARGV[2] then
  return redis.error_reply('stat buffer: flush lease lost')
end
local previous = '1'
local id = redis.call('GET', KEYS[4])
if not id then
  if redis.call('EXISTS', KEYS[3]) == 1 then
    return redis.error_reply('stat buffer: pending batch has no id')
  end
  if redis.call('EXISTS', KEYS[1]) == 0 then
    return {}
  end
  previous = '0'
  id = ARGV[1]
  redis.call('RENAME', KEYS[1], KEYS[3])
  redis.call('SET', KEYS[4], id)
  redis.call('DEL', KEYS[2])
  if KEYS[6] then
    redis.call('DEL', KEYS[6])
  end
end
local out = {id, previous}
local values = redis.call('HGETALL', KEYS[3])
for i = 1, #values do
  out[#out + 1] = values[i]
end
return out
`)

var statAck = redis.NewScript(`
if redis.call('GET', KEYS[4]) == ARGV[1] then
  redis.call('DEL', KEYS[3], KEYS[4])
  if KEYS[6] then
    redis.call('DEL', KEYS[6])
  end
  return 1
end
return 0
`)

var statFailed = redis.NewScript(`
if redis.call('GET', KEYS[4]) == ARGV[1] then
  return redis.call('INCR', KEYS[6])
end
return 0
`)

// StatBuffer aggregates integer statistics in Redis and flushes them in
// batches, periodically and when a threshold is reached. A batch stays in
// Redis until the sink reports success.
//
// Replicas sharing a buffer take a renewable lease in Redis before extracting
// a batch, so only one of them flushes at a time.
//
// It is for statistics only (views, clicks, impressions). Do not use it for
// financial ledgers, balances or any other data that must not depend on Redis
// persistence.
type StatBuffer struct {
	rdb  *redis.Client
	opts StatBufferOptions
	name string
	keys []string
	sink StatSink

	flushLock chan struct{}
	trigger   chan struct{}

	mu            sync.Mutex
	started       bool
	closed        bool
	stop          chan struct{}
	done          chan struct{}
	adds          sync.WaitGroup
	closeMu       sync.Mutex
	closeErr      error
	finished      bool
	background    context.Context
	cancelBg      context.CancelFunc
	retryTimeout  time.Duration
	manualFlushed atomic.Bool
	recovered     chan struct{}

	cleanup       func(context.Context) (bool, error)
	cleanupEvery  time.Duration
	cleanupFirst  time.Duration
	cleanupDone   chan struct{}
	cleanupCancel context.CancelFunc
}

// NewStatBuffer creates a buffer. Call Start to flush in the background;
// Flush works without it. Services use kitexx.Runtime.NewStatBuffer, which
// persists to MySQL and flushes on shutdown.
func NewStatBuffer(rdb *redis.Client, opts StatBufferOptions, sink StatSink) (*StatBuffer, error) {
	if rdb == nil {
		return nil, errors.New("redisx: StatBuffer needs redis.enabled: true")
	}
	if !statName.MatchString(opts.Name) {
		return nil, fmt.Errorf("redisx: StatBuffer name %q: letters, digits, _, . and -, at most 64 characters", opts.Name)
	}
	if sink == nil {
		return nil, errors.New("redisx: StatBuffer needs a sink")
	}
	if opts.FlushInterval < 0 || opts.Threshold < 0 || opts.FlushTimeout < 0 || opts.FieldThreshold < 0 {
		return nil, errors.New("redisx: StatBuffer interval, threshold and timeout must not be negative")
	}
	if opts.FlushInterval == 0 {
		opts.FlushInterval = defaultStatInterval
	}
	if opts.Threshold == 0 {
		opts.Threshold = defaultStatThreshold
	}
	if opts.FieldThreshold == 0 {
		opts.FieldThreshold = defaultStatFieldThreshold
	}
	if opts.FlushTimeout == 0 {
		opts.FlushTimeout = defaultStatTimeout
	}
	name := opts.Name
	if ns := Namespace(rdb); ns != "" {
		name = ns + ":" + opts.Name
	}
	// The hash tag keeps all keys in one cluster slot.
	sum := sha256.Sum256([]byte(name))
	prefix := "stat:{" + hex.EncodeToString(sum[:16]) + "}:"
	bg, cancel := context.WithCancel(context.Background())
	return &StatBuffer{
		rdb:       rdb,
		opts:      opts,
		name:      name,
		keys:      []string{prefix + "active", prefix + "count", prefix + "pending", prefix + "batch", prefix + "lease", prefix + "retries"},
		sink:      sink,
		flushLock: make(chan struct{}, 1),
		trigger:   make(chan struct{}, 1),
		recovered: make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),

		background:   bg,
		cancelBg:     cancel,
		retryTimeout: opts.FlushTimeout,
		cleanupEvery: defaultStatCleanupEvery,
		cleanupFirst: defaultStatCleanupFirst,
	}, nil
}

// Name returns the namespaced name stored with the counters.
func (b *StatBuffer) Name() string { return b.name }

// PendingBatch returns the id of the batch waiting in Redis for persistence
// or acknowledgement, or "" when there is none.
func (b *StatBuffer) PendingBatch(ctx context.Context) (string, error) {
	id, err := statPending.Run(ctx, b.rdb, b.keys[:4]).Text()
	if err != nil {
		return "", fmt.Errorf("redisx: stat buffer %s: read pending batch: %w", b.name, err)
	}
	return id, nil
}

var statPending = redis.NewScript(`
local id = redis.call('GET', KEYS[4])
if id then
  return id
end
if redis.call('EXISTS', KEYS[3]) == 1 then
  return redis.error_reply('stat buffer: pending batch has no id')
end
return ''
`)

// SetCleanup registers maintenance that runs periodically after Start.
// fn returns true when more work remains and it should run again soon.
// Call it before Start. kitexx uses it to remove old idempotency records.
func (b *StatBuffer) SetCleanup(fn func(ctx context.Context) (more bool, err error)) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.started || b.closed {
		return errors.New("redisx: StatBuffer cleanup must be set before Start")
	}
	b.cleanup = fn
	return nil
}

// Incr adds 1 to key.
func (b *StatBuffer) Incr(ctx context.Context, key string) error {
	return b.Add(ctx, key, 1)
}

// Add adds delta (negative values subtract) to key. A zero delta does
// nothing. When the threshold is reached the background loop is signalled;
// Add does not wait for persistence.
func (b *StatBuffer) Add(ctx context.Context, key string, delta int64) error {
	if key == "" || !utf8.ValidString(key) || utf8.RuneCountInString(key) > 255 {
		return errors.New("redisx: StatBuffer key must be 1 to 255 characters of UTF-8")
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrStatBufferClosed
	}
	if delta == 0 {
		b.mu.Unlock()
		return nil
	}
	b.adds.Add(1)
	b.mu.Unlock()
	defer b.adds.Done()

	res, err := statAdd.Run(ctx, b.rdb, b.keys[:4], key, strconv.FormatInt(delta, 10)).Int64Slice()
	if err != nil {
		return fmt.Errorf("redisx: stat buffer %s: add: %w", b.name, err)
	}
	if len(res) != 2 {
		return fmt.Errorf("redisx: stat buffer %s: add: unexpected reply", b.name)
	}
	if res[0] >= b.opts.Threshold || res[1] >= int64(b.opts.FieldThreshold) {
		select {
		case b.trigger <- struct{}{}:
		default:
		}
	}
	return nil
}

// Start starts the background loop. Calling it more than once, or after
// Close, has no further effect.
func (b *StatBuffer) Start() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.started || b.closed {
		return
	}
	b.started = true
	if b.cleanup != nil {
		ctx, cancel := context.WithCancel(context.Background())
		b.cleanupCancel = cancel
		b.cleanupDone = make(chan struct{})
		go b.cleanupLoop(ctx)
	}
	go b.loop()
}

func (b *StatBuffer) cleanupLoop(ctx context.Context) {
	defer close(b.cleanupDone)
	first := b.cleanupFirst
	if first > 1 {
		// Spread the first cleanup of replicas that start together.
		first += time.Duration(mathrand.Int64N(int64(first / 2)))
	}
	timer := time.NewTimer(first)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		more := b.runCleanup(ctx)
		next := b.cleanupEvery
		if more {
			next = min(next, b.cleanupFirst)
		}
		timer.Reset(next)
	}
}

func (b *StatBuffer) runCleanup(parent context.Context) (more bool) {
	ctx, cancel := context.WithTimeout(parent, max(b.opts.FlushTimeout, 30*time.Second))
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			more = false
			zlog.Error("stat buffer cleanup failed", zlog.Str("stat_buffer", b.name), zlog.Any("panic", fmt.Sprint(r)))
		}
	}()
	more, err := b.cleanup(ctx)
	if err != nil && parent.Err() == nil {
		zlog.Warn("stat buffer cleanup failed", zlog.Str("stat_buffer", b.name), zlog.Err(err))
	}
	return more && err == nil
}

func (b *StatBuffer) loop() {
	defer close(b.done)
	tick := time.NewTicker(b.opts.FlushInterval)
	defer tick.Stop()
	retry := time.NewTimer(b.opts.FlushInterval)
	retry.Stop()
	defer retry.Stop()

	failed := false
	var delay time.Duration
	run := func() {
		b.manualFlushed.Store(false)
		err := b.backgroundFlush()
		if errors.Is(err, errStatSkipped) {
			if failed {
				retry.Reset(delay)
			}
			return
		}
		if err != nil {
			failed = true
			delay = statRetryDelay(b.opts.FlushInterval, delay)
			retry.Reset(delay)
			return
		}
		if failed {
			tick.Reset(b.opts.FlushInterval)
		}
		failed = false
		delay = 0
	}
	recoverManual := func() {
		if b.manualFlushed.Swap(false) && failed {
			retry.Stop()
			tick.Reset(b.opts.FlushInterval)
			failed = false
			delay = 0
		}
	}

	// Recover a batch left pending by a previous process.
	ctx, cancel := context.WithTimeout(b.background, b.opts.FlushTimeout)
	pending, err := b.rdb.Exists(ctx, b.keys[3]).Result()
	cancel()
	if err != nil || pending > 0 {
		run()
	}
	for {
		ticks, retries := tick.C, (<-chan time.Time)(nil)
		if failed {
			ticks, retries = nil, retry.C
		}
		select {
		case <-b.stop:
			return
		case <-ticks:
			run()
		case <-retries:
			run()
		case <-b.recovered:
			recoverManual()
		case <-b.trigger:
			recoverManual()
			// After a failure wait for the periodic retry instead of
			// sending every further increment to the failing sink.
			if !failed {
				run()
			}
		}
	}
}

var errStatSkipped = errors.New("redisx: stat buffer flush skipped")

// statRetryDelay doubles the wait between background retries after failures,
// up to one minute or FlushInterval, whichever is longer.
func statRetryDelay(base, previous time.Duration) time.Duration {
	if previous <= 0 {
		return base
	}
	limit := max(base, time.Minute)
	if previous >= limit-previous {
		return limit
	}
	return previous * 2
}

func (b *StatBuffer) currentFlushTimeout() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.retryTimeout
}

func statRetryTimeout(base time.Duration, failures int) time.Duration {
	t := base
	for i := 0; i < min(failures, 3); i++ {
		if t > time.Duration(math.MaxInt64/2) {
			return time.Duration(math.MaxInt64)
		}
		t *= 2
	}
	return t
}

func (b *StatBuffer) backgroundFlush() (err error) {
	timeout := b.currentFlushTimeout()
	// Another replica may have failed on the same large batch.
	readCtx, readCancel := context.WithTimeout(b.background, b.opts.FlushTimeout)
	failures, readErr := b.rdb.Get(readCtx, b.keys[5]).Int()
	readCancel()
	if readErr == nil {
		timeout = statRetryTimeout(b.opts.FlushTimeout, failures)
	} else if errors.Is(readErr, redis.Nil) {
		timeout = b.opts.FlushTimeout
	}

	ctx, cancel := context.WithTimeout(b.background, timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("redisx: stat buffer %s: flush panicked: %v", b.name, r)
			zlog.Error("stat buffer flush failed", zlog.Str("stat_buffer", b.name), zlog.Err(err))
		}
	}()
	if err = b.flushMode(ctx, false); err != nil && !errors.Is(err, errStatSkipped) {
		zlog.Warn("stat buffer flush failed; increments stay in Redis", zlog.Str("stat_buffer", b.name), zlog.Err(err))
	}
	return err
}

// Flush persists a pending batch and the increments aggregated so far.
// When another replica is flushing the same buffer, Flush waits for its lease
// until ctx ends and then flushes itself.
func (b *StatBuffer) Flush(ctx context.Context) error {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return ErrStatBufferClosed
	}
	err := b.flush(ctx)
	if err == nil {
		b.manualFlushed.Store(true)
		select {
		case b.recovered <- struct{}{}:
		default:
		}
	}
	return err
}

func (b *StatBuffer) lockFlush(ctx context.Context) error {
	select {
	case b.flushLock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *StatBuffer) unlockFlush() { <-b.flushLock }

func randomStatID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func (b *StatBuffer) leaseTTL() time.Duration {
	// Renewed while the flush runs; expires by itself when a process dies.
	return max(b.opts.FlushTimeout, 5*time.Second)
}

func (b *StatBuffer) acquireLease(ctx context.Context, wait bool, lost context.CancelFunc) (*lease.Lease, string, error) {
	owner, err := randomStatID()
	if err != nil {
		return nil, "", err
	}
	delay := 10 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		l, err := lease.Take(ctx, b.rdb, b.keys[4], owner, b.leaseTTL(), func(error) { lost() })
		if err != nil {
			return nil, "", fmt.Errorf("redisx: stat buffer %s: acquire flush lease: %w", b.name, err)
		}
		if l != nil {
			return l, owner, nil
		}
		if !wait {
			return nil, "", errStatSkipped
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, "", fmt.Errorf("redisx: stat buffer %s: wait for another flush: %w", b.name, ctx.Err())
		case <-timer.C:
		}
		delay = min(delay*2, 100*time.Millisecond)
	}
}

func (b *StatBuffer) flush(ctx context.Context) error {
	return b.flushMode(ctx, true)
}

func (b *StatBuffer) flushMode(ctx context.Context, wait bool) (err error) {
	start := time.Now()
	if wait {
		if err := b.lockFlush(ctx); err != nil {
			metricsx.RecordStatBufferFlush(b.opts.Name, "error", time.Since(start))
			return err
		}
	} else {
		select {
		case b.flushLock <- struct{}{}:
		default:
			metricsx.RecordStatBufferFlush(b.opts.Name, "skipped", 0)
			return errStatSkipped
		}
	}
	defer b.unlockFlush()

	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	l, owner, err := b.acquireLease(ctx, wait, cancel)
	if errors.Is(err, errStatSkipped) {
		metricsx.RecordStatBufferFlush(b.opts.Name, "skipped", 0)
		return err
	}
	worked := false
	defer func() {
		if l != nil {
			if rerr := l.Release(ctx); rerr != nil {
				zlog.Warn("stat buffer flush lease not released; it expires by itself", zlog.Str("stat_buffer", b.name), zlog.Err(rerr))
			}
		}
		if r := recover(); r != nil {
			metricsx.RecordStatBufferFlush(b.opts.Name, "error", time.Since(start))
			panic(r)
		}
		if err != nil {
			metricsx.RecordStatBufferFlush(b.opts.Name, "error", time.Since(start))
		} else if worked {
			metricsx.RecordStatBufferFlush(b.opts.Name, "success", time.Since(start))
		}
	}()
	if err != nil {
		return err
	}

	// At most two batches: one left pending, then the current increments.
	// Continuous writers must not keep a flush running forever.
	for i := 0; i < 2; i++ {
		previous, more, ferr := b.flushOne(lctx, owner)
		if ferr != nil {
			if l.Lost() != nil {
				return errors.Join(ferr, fmt.Errorf("redisx: stat buffer %s: flush lease lost: %w", b.name, l.Lost()))
			}
			return ferr
		}
		if more {
			worked = true
		}
		if !more || !previous {
			return nil
		}
	}
	return nil
}

func (b *StatBuffer) flushOne(ctx context.Context, owner string) (previous, more bool, err error) {
	id, err := randomStatID()
	if err != nil {
		return false, false, err
	}
	res, err := statExtract.Run(ctx, b.rdb, b.keys, id, owner).StringSlice()
	if err != nil {
		return false, false, fmt.Errorf("redisx: stat buffer %s: extract: %w", b.name, err)
	}
	if len(res) == 0 {
		return false, false, nil
	}
	if len(res) < 2 || len(res)%2 != 0 {
		return false, false, fmt.Errorf("redisx: stat buffer %s: malformed batch", b.name)
	}
	batch := StatBatch{ID: res[0], Buffer: b.name, Values: make(map[string]int64, (len(res)-2)/2)}
	for i := 2; i < len(res); i += 2 {
		v, err := strconv.ParseInt(res[i+1], 10, 64)
		if err != nil {
			return false, false, fmt.Errorf("redisx: stat buffer %s: batch %s: invalid counter: %w", b.name, batch.ID, err)
		}
		batch.Values[res[i]] = v
	}
	metricsx.RecordStatBufferBatch(b.opts.Name, len(batch.Values))
	failed := func(err error) (bool, bool, error) {
		if len(batch.Values) >= b.opts.FieldThreshold {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			n, rerr := statFailed.Run(rctx, b.rdb, b.keys, batch.ID).Int()
			cancel()
			b.mu.Lock()
			if rerr == nil {
				b.retryTimeout = statRetryTimeout(b.opts.FlushTimeout, n)
			} else {
				b.retryTimeout = statRetryTimeout(b.retryTimeout, 1)
				if limit := statRetryTimeout(b.opts.FlushTimeout, 3); b.retryTimeout > limit {
					b.retryTimeout = limit
				}
			}
			b.mu.Unlock()
		}
		return false, false, err
	}
	if err := b.sink(ctx, batch); err != nil {
		return failed(fmt.Errorf("redisx: stat buffer %s: persist batch %s: %w", b.name, batch.ID, err))
	}
	if err := statAck.Run(ctx, b.rdb, b.keys, batch.ID).Err(); err != nil {
		return failed(fmt.Errorf("redisx: stat buffer %s: acknowledge batch %s: %w", b.name, batch.ID, err))
	}
	b.mu.Lock()
	b.retryTimeout = b.opts.FlushTimeout
	b.mu.Unlock()
	return res[1] == "1", true, nil
}

// CloseTimeout is the total time Close allows for stopping the background
// loop and performing the final flush. It grows with FlushTimeout and with
// the increased timeout of a failed large batch.
func (b *StatBuffer) CloseTimeout() time.Duration {
	t := b.currentFlushTimeout()
	base := b.opts.FlushTimeout
	if t > time.Duration(math.MaxInt64)-base {
		return time.Duration(math.MaxInt64)
	}
	return max(8*time.Second, t+base)
}

// Close stops the buffer and flushes it, within CloseTimeout.
func (b *StatBuffer) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), b.CloseTimeout())
	defer cancel()
	return b.CloseContext(ctx)
}

func waitStatDone(ch <-chan struct{}, d time.Duration, ctx context.Context) bool {
	if d <= 0 {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
		return true
	case <-t.C:
		return false
	case <-ctx.Done():
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
}

// CloseContext refuses new increments, stops the background loop and flushes
// what remains. A background flush that uses too much of the time is
// cancelled, leaving its batch pending, so that the final flush can still
// run. If the final flush fails, the increments stay in Redis for the next
// process. It does not close the Redis client.
func (b *StatBuffer) CloseContext(ctx context.Context) error {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()
	if b.finished {
		return b.closeErr
	}
	b.finished = true

	b.mu.Lock()
	b.closed = true
	started := b.started
	cleanupCancel := b.cleanupCancel
	cleanupDone := b.cleanupDone
	close(b.stop)
	b.mu.Unlock()
	defer b.cancelBg()

	if cleanupCancel != nil {
		cleanupCancel()
	}

	// Reserve half of the remaining time for the final flush.
	budget := b.CloseTimeout()
	if deadline, ok := ctx.Deadline(); ok {
		budget = max(time.Until(deadline), 0)
	}
	begin := time.Now()
	stopDeadline := begin.Add(budget / 2)

	var errs []error
	if started {
		if !waitStatDone(b.done, time.Until(stopDeadline), ctx) {
			b.cancelBg()
			// Give the cancelled flush a little time to release its lease.
			grace := min(time.Second, max(time.Duration(0), budget-time.Since(begin))/4)
			if !waitStatDone(b.done, grace, ctx) {
				errs = append(errs, fmt.Errorf("redisx: stat buffer %s: stop: background flush did not stop", b.name))
			}
		}
	}
	if cleanupDone != nil {
		grace := min(time.Second, max(time.Duration(0), budget-time.Since(begin))/4)
		if !waitStatDone(cleanupDone, grace, ctx) {
			errs = append(errs, fmt.Errorf("redisx: stat buffer %s: stop: cleanup did not stop", b.name))
		}
	}

	added := make(chan struct{})
	go func() {
		b.adds.Wait()
		close(added)
	}()
	addWait := max(time.Duration(0), budget-time.Since(begin)) / 2
	if !waitStatDone(added, addWait, ctx) {
		errs = append(errs, fmt.Errorf("redisx: stat buffer %s: wait for increments: timed out", b.name))
	}

	// Try the final flush even when stopping reported a problem.
	if err := b.flush(ctx); err != nil {
		errs = append(errs, err)
	}
	b.closeErr = errors.Join(errs...)
	return b.closeErr
}

// Stop cancels the background loop without flushing and refuses new
// increments. Increments remain in Redis.
func (b *StatBuffer) Stop() {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()
	if b.finished {
		return
	}
	b.finished = true
	b.mu.Lock()
	b.closed = true
	started := b.started
	cleanupCancel := b.cleanupCancel
	cleanupDone := b.cleanupDone
	close(b.stop)
	b.mu.Unlock()
	b.cancelBg()
	if cleanupCancel != nil {
		cleanupCancel()
	}
	if started {
		<-b.done
	}
	if cleanupDone != nil {
		<-cleanupDone
	}
}

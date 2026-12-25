// Package idx makes the unique numbers of the business: bet numbers, order
// and statement numbers, anything that must be unique across every replica
// of a service, roughly ordered by time, and not a count anyone can read off.
//
// An id is a 53-bit integer, so that it is exact everywhere it travels: a
// JSON number, a JavaScript Number (whose integers end at 2^53), a Go int64,
// a BIGINT column. The 64-bit snowflake that Twitter, Discord and the big
// Chinese generators use has to be carried as a string past the gateway and
// breaks wherever someone forgets (a front end, a log, a spreadsheet); at our
// scale the extra bits buy nothing, so the id itself is made safe instead.
// The algorithm is the snowflake one, 30 lines; what matters is around it
// (instance leases, clock going back), which no library does for us.
//
// Layout, high to low: 41 bits of milliseconds since 2026-01-01 (good until
// 2095), then 12 bits split between instance and sequence by `id.instance_bits`
// (default 5: 32 instances per service, 128 ids per millisecond per instance,
// 128k a second; a project with few replicas and many ids sets 3 + 9). Ids
// from one instance strictly increase; across instances they are ordered to
// the millisecond. The split can change later: the time bits above it keep
// old and new ids apart.
//
// The instance number is leased in Redis (idx:<service>:<n>, renewed in the
// background, released at shutdown): a new replica takes a free one, a
// crashed one's frees itself after the lease. Without Redis the number is
// INSTANCE_ID. Without either, only a local run may fall back to a hostname
// hash (with a warning); a deployment fails at the first Next instead of
// risking a duplicate.
//
// Refusing beats repeating at every other point as well. A generator whose
// lease may have run out (Redis has not answered for 80 seconds), or that
// was closed, makes no more ids. And a number that is free without a trace of
// having been given back may still be in use: Redis was restarted without its
// data, or a failover lost the last writes, and the replica that holds the
// number learns of it at its next renewal, seconds later. So a replica that
// takes such a number first claims it and waits (settle) before it makes the
// first id, and a holder that finds a claim on its number takes it back.
//
// idx 生成业务唯一号：注单号、订单号、流水号——跨副本唯一、按时间有序、看不出数量。
// 53 位整数，所以到哪都是精确的：JSON 数字、JavaScript 的 Number（整数到 2^53 为止）、Go 的
// int64、BIGINT 列。64 位雪花过了网关必须转字串，哪里忘了就丢精度；我们的规模用不着那几位，
// 所以让号本身安全。高 41 位毫秒（起点 2026-01-01，够到 2095），低 12 位按 `id.instance_bits`
// 分给实例号和序列（默认 5 + 7：每服务 32 副本，每副本每毫秒 128 个）。实例号靠 Redis 租约；
// 没有 Redis 用 INSTANCE_ID；两者都没有只有本机允许主机名哈希兜底，线上第一次取号就报错。
// 其他拿不准的时候也一样宁可不给：80 秒没续上租约、或已经关闭的生成器不再出号。一个号空着却没有
// “正常归还”的记号，可能是 Redis 丢了数据、原来的副本还在用，新副本先认领、等一会儿（settle）
// 再出第一个号，原来的副本续租时看到有人认领就把号收回去。
package idx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/zlog"
)

// Epoch is the zero of the timestamp bits: 2026-01-01T00:00:00Z. It is for
// reading; the generator does not look at it.
var Epoch = time.UnixMilli(epochMs).UTC()

const (
	epochMs   = 1767225600000 // 2026-01-01T00:00:00Z; changing it would repeat the ids of the past
	timeBits  = 41
	lowBits   = 12                 // instance + sequence
	totalBits = timeBits + lowBits // 53: exact in a float64 / JSON number
	// DefaultInstanceBits splits the low 12 bits 5 + 7 by default.
	DefaultInstanceBits = 5
)

const (
	// leaseTTL is how long a number stays taken after its holder died, and,
	// less leaseMargin, how long a holder that cannot reach Redis goes on:
	// it stops before the number can be somebody else's.
	leaseTTL    = 90 * time.Second
	leaseMargin = 10 * time.Second
	renewEvery  = 5 * time.Second
	retryEvery  = time.Second // after a renewal that failed
	// settle is how long a claimed number waits for a holder that lost its
	// key without knowing: one renewal, and one more for an attempt that
	// failed while Redis came back.
	settle = 2 * renewEvery
	// maxClockBack is how far the clock may step back and be waited out.
	maxClockBack = 5 * time.Second
	// releasedFor keeps the note "given back" of a number nobody took since.
	releasedFor = 30 * 24 * time.Hour
)

var settleFor = settle // shorter in the tests

// MaxID is the largest id the generator makes, 2^53 - 1: JavaScript's
// Number.MAX_SAFE_INTEGER.
const MaxID = 1<<totalBits - 1

// InstanceEnv overrides the instance number when there is no Redis to lease
// one from (0 to 2^instance_bits - 1).
const InstanceEnv = "INSTANCE_ID"

// Config is the `id:` section.
type Config struct {
	// InstanceBits of the low 12: how many replicas of one service may run
	// (2^n) against how many ids each makes per millisecond (2^(12-n)).
	// Default 5: 32 replicas, 128 a millisecond each. 1 to 10.
	InstanceBits int `yaml:"instance_bits"`
}

func (c Config) instanceBits() int {
	if c.InstanceBits == 0 {
		return DefaultInstanceBits
	}
	return c.InstanceBits
}

// Validate checks the split.
func (c Config) Validate() error {
	if b := c.instanceBits(); b < 1 || b > 10 {
		return fmt.Errorf("id.instance_bits %d: 1 to 10 (the other of the 12 low bits are the sequence)", b)
	}
	return nil
}

// Generator makes ids for one instance of a service.
type Generator struct {
	instanceBits uint
	seqBits      uint
	service      string
	rdb          *redis.Client
	value        string // what our lease keys hold: hostname and a random token
	settle       time.Duration
	stop         chan struct{}
	stopOnce     sync.Once
	done         chan struct{}

	mu       sync.Mutex
	instance int64 // -1 while there is none (the number was lost, a new one is being leased)
	lastMs   int64
	seq      int64
	renewed  time.Time // when the last successful renewal was sent; the lease is counted from there
	// unleased: no Redis and no INSTANCE_ID in a deployment; Next refuses.
	unleased bool
	closed   bool
}

// Options of New beyond the configuration.
type Options struct {
	// Local allows the hostname-hash fallback when there is neither Redis
	// nor INSTANCE_ID: a laptop run. A deployment leaves it false and gets
	// an error from Next instead of a possible duplicate. With Redis it takes
	// a number without waiting for a holder that may not know that it lost it.
	Local bool
}

// New makes the generator of service: with rdb it leases an instance number
// and keeps renewing it; without, it reads INSTANCE_ID. It returns when the
// first id can be made. That takes ten seconds longer for a number that nobody
// gave back (the first start of a service, or Redis lost its data), so ctx
// has to allow for it; see StartTimeout.
func New(ctx context.Context, rdb *redis.Client, service string, cfg Config, opts Options) (*Generator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	host, _ := os.Hostname()
	g := &Generator{service: service, rdb: rdb, value: host + "/" + randomToken(), settle: settleFor, instance: -1, stop: make(chan struct{}), done: make(chan struct{})}
	g.instanceBits = uint(cfg.instanceBits())
	g.seqBits = uint(lowBits) - g.instanceBits
	if opts.Local {
		g.settle = 0
	}
	if rdb != nil {
		if err := g.lease(ctx); err != nil {
			return nil, err
		}
		zlog.Info("id generator ready", zlog.Int("instance", g.instance), zlog.Int("instances_max", g.maxInstance()+1), zlog.Int("per_ms", 1<<g.seqBits), zlog.Str("lease", g.key(g.instance)))
		go g.keep()
		return g, nil
	}
	close(g.done)
	if v := os.Getenv(InstanceEnv); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n > g.maxInstance() {
			return nil, fmt.Errorf("idx: %s=%q: an integer 0 to %d (id.instance_bits %d)", InstanceEnv, v, g.maxInstance(), g.instanceBits)
		}
		g.instance = int64(n)
		zlog.Info("id generator ready", zlog.Int("instance", n), zlog.Str("source", InstanceEnv))
		return g, nil
	}
	if !opts.Local {
		g.unleased = true
		zlog.Warn("id generator has no instance number: redis is off and "+InstanceEnv+" is not set; rt.ID.Next() will fail (a duplicate id is worse)", zlog.Str("hint", "redis.enabled: true leases a number per replica; or the deployment sets "+InstanceEnv))
		return g, nil
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(host))
	g.instance = int64(h.Sum32()) & int64(g.maxInstance())
	zlog.Warn("id generator without redis: the instance number is a hash of the hostname (local run only)", zlog.Int("instance", g.instance), zlog.Str("hostname", host))
	return g, nil
}

// StartTimeout is what the ctx of New should allow: a number that has to
// settle, and has to do so again because the first one was taken back.
const StartTimeout = 3*settle + 10*time.Second

func (g *Generator) maxInstance() int { return 1<<g.instanceBits - 1 }
func (g *Generator) maxSeq() int64    { return 1<<g.seqBits - 1 }

// Why there is no id. Next panics with them, NextContext returns them.
var (
	// ErrNoInstance: a deployment without Redis and without INSTANCE_ID; the
	// generator refuses rather than risk a duplicate.
	ErrNoInstance = errors.New("idx: no instance number: set redis.enabled: true (a lease per replica) or " + InstanceEnv)
	// ErrLeaseLost: the lease on the instance number may have run out
	// (Redis has not answered for long), or the number went to another
	// replica and a new one is being leased.
	ErrLeaseLost = errors.New("idx: the lease on the instance number is not certain any more (is redis reachable?); no id rather than one that another replica makes too")
	// ErrClosed: the generator was closed, its number may be another's by now.
	ErrClosed = errors.New("idx: the generator is closed")
	// ErrClockBack: the clock stepped back by more than can be waited out.
	ErrClockBack = errors.New("idx: the clock of this machine stepped back; no ids until it has caught up")
)

// Next is a new id, greater than every id this instance made before. It
// panics when there can be none (ErrNoInstance, ErrLeaseLost, ErrClosed,
// ErrClockBack); the framework's recovery turns that into a failed request
// and a clear log. NextContext returns the error instead.
func (g *Generator) Next() int64 {
	id, err := g.NextContext(context.Background())
	if err != nil {
		panic(err)
	}
	return id
}

// NextContext is Next with the reason as an error, and with an end to the
// wait for a clock that stepped back a little.
func (g *Generator) NextContext(ctx context.Context) (int64, error) {
	for {
		id, wait, err := g.next()
		if err != nil {
			return 0, err
		}
		if wait == 0 {
			return id, nil
		}
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return 0, ctx.Err()
		}
	}
}

// next is an id, or how long to wait before asking again: a full
// millisecond, or a clock that went back (waited out rather than repeating).
func (g *Generator) next() (id int64, wait time.Duration, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.closed:
		return 0, 0, ErrClosed
	case g.unleased:
		return 0, 0, ErrNoInstance
	case g.rdb != nil && (g.instance < 0 || !g.leaseCertain()):
		return 0, 0, ErrLeaseLost
	}
	at := time.Now()
	now := at.UnixMilli() - epochMs
	if back := time.Duration(g.lastMs-now) * time.Millisecond; back > maxClockBack {
		return 0, 0, fmt.Errorf("%w (it is %s behind)", ErrClockBack, back)
	} else if back > 0 {
		return 0, back, nil
	}
	if now == g.lastMs {
		if g.seq == g.maxSeq() {
			return 0, at.Truncate(time.Millisecond).Add(time.Millisecond).Sub(at), nil
		}
		g.seq++
	} else {
		g.lastMs, g.seq = now, 0
	}
	return now<<lowBits | g.instance<<g.seqBits | g.seq, 0, nil
}

// leaseCertain says whether the key in Redis is still there for sure. By both
// clocks: the monotonic one stands still while a machine is suspended, the
// wall clock may be set.
func (g *Generator) leaseCertain() bool {
	const certain = leaseTTL - leaseMargin
	now := time.Now()
	return now.Sub(g.renewed) < certain && now.Round(0).Sub(g.renewed.Round(0)) < certain
}

// Instance is this generator's instance number, -1 while it has none.
func (g *Generator) Instance() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return int(g.instance)
}

// Close gives the instance number back (the runtime does, once nothing makes
// ids any more). The generator makes no id after it.
func (g *Generator) Close() error {
	g.stopOnce.Do(func() { close(g.stop) })
	<-g.done
	g.mu.Lock()
	first, instance, lastMs := !g.closed, g.instance, g.lastMs
	g.closed = true
	g.mu.Unlock()
	if g.rdb == nil || !first || instance < 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return releaseScript.Run(ctx, g.rdb, []string{g.key(instance)}, g.value, lastMs, releasedFor.Milliseconds()).Err()
}

// Time is when id was made (to the millisecond).
func Time(id int64) time.Time {
	return time.UnixMilli(epochMs + id>>lowBits).UTC()
}

// Instance is the instance number that made id, for a generator with
// instanceBits of instance bits (the default when 0).
func Instance(id int64, instanceBits int) int {
	if instanceBits == 0 {
		instanceBits = DefaultInstanceBits
	}
	return int(id >> (lowBits - uint(instanceBits)) & (1<<instanceBits - 1))
}

func (g *Generator) key(n int64) string { return "idx:" + g.service + ":" + strconv.FormatInt(n, 10) }

// lease takes a free instance number: one that was given back if there is
// one, and it is ours at once; else one without a trace, which is claimed and
// has to settle.
func (g *Generator) lease(ctx context.Context) error {
	for {
		sent := time.Now()
		res, err := leaseScript.Run(ctx, g.rdb, []string{"idx:" + g.service + ":"}, g.value, leaseTTL.Milliseconds(), g.maxInstance(), g.settle.Milliseconds(),
			sent.Add(maxClockBack).UnixMilli()-epochMs).Int64Slice()
		if err != nil {
			return fmt.Errorf("idx: lease an instance number: %w", err)
		}
		n, lastMs := res[0], res[1]
		if n < 0 {
			return fmt.Errorf("idx: all %d instance numbers of %s are leased (raise id.instance_bits, or replicas ended without giving theirs back: they expire in %s)", g.maxInstance()+1, g.service, leaseTTL)
		}
		if lastMs < 0 { // claimed
			zlog.Info("id generator: the instance number is free, but nobody gave it back; waiting for a replica that may still use it", zlog.Int("instance", n), zlog.Dur("wait", g.settle))
			select {
			case <-time.After(g.settle):
			case <-ctx.Done():
				return fmt.Errorf("idx: lease an instance number: %w", ctx.Err())
			case <-g.stop:
				return ErrClosed
			}
			sent = time.Now()
			ok, err := confirmScript.Run(ctx, g.rdb, []string{g.key(n)}, g.value, leaseTTL.Milliseconds()).Int()
			if err != nil {
				return fmt.Errorf("idx: lease an instance number: %w", err)
			}
			if ok == 0 {
				zlog.Info("id generator: the replica that uses the instance number took it back; trying another", zlog.Int("instance", n))
				continue
			}
		}
		g.mu.Lock()
		// The last holder's clock may be ahead of ours: go on after its ids.
		g.instance, g.renewed, g.lastMs = n, sent, max(g.lastMs, lastMs)
		g.mu.Unlock()
		return nil
	}
}

// keep renews the lease. A key that vanished (Redis lost its data) is set
// again; a number that went to another replica is given up for a new one.
func (g *Generator) keep() {
	defer close(g.done)
	wait, failing := renewEvery, false
	for {
		t := time.NewTimer(wait)
		select {
		case <-g.stop:
			t.Stop()
			return
		case <-t.C:
		}
		err := g.renew()
		switch {
		case err != nil && !failing:
			zlog.Warn("idx: lease not renewed; trying again every second, no more ids after "+(leaseTTL-leaseMargin).String()+" without it", zlog.Err(err))
		case err == nil && failing:
			zlog.Info("idx: lease renewed again", zlog.Int("instance", g.Instance()))
		}
		if failing = err != nil; failing {
			wait = retryEvery
		} else {
			wait = renewEvery
		}
	}
}

func (g *Generator) renew() error {
	if n := int64(g.Instance()); n >= 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		sent := time.Now()
		res, err := renewScript.Run(ctx, g.rdb, []string{g.key(n)}, g.value, leaseTTL.Milliseconds()).Int()
		if err != nil {
			return err
		}
		if res != notOurs {
			if res == takenBack {
				zlog.Warn("idx: the lease on the instance number had vanished from redis (restarted without its data?); taken back", zlog.Int("instance", n))
			}
			g.mu.Lock()
			g.renewed = sent
			g.mu.Unlock()
			return nil
		}
		zlog.Error("idx: the instance number belongs to another replica now; no ids until a new one is leased", zlog.Int("instance", n))
		g.mu.Lock()
		g.instance = -1
		g.mu.Unlock()
	}
	ctx, cancel := context.WithTimeout(context.Background(), StartTimeout)
	defer cancel()
	if err := g.lease(ctx); err != nil {
		return err
	}
	zlog.Warn("idx: moved to another instance number", zlog.Int("instance", g.Instance()))
	return nil
}

// What a lease key holds: "<hostname>/<token>" of the replica that has the
// number, with "new/" in front while it is only claimed. "<key>:released" is
// the note that the number was given back, and holds the last millisecond it
// made an id in.
const (
	notOurs   = 0
	takenBack = 2
)

var (
	// leaseScript looks at the numbers in order: {n, last ms} for one that
	// was given back (or, with a wait of 0 in ARGV[4], for any free one),
	// {n, -1} for a claim, {-1, 0} when all are taken. A number whose last
	// id is from later than ARGV[5], the furthest our clock could wait for,
	// was used by a machine with a wrong clock and is passed over.
	leaseScript = redis.NewScript(`
local claim = -1
for n = 0, tonumber(ARGV[3]) do
  local key = KEYS[1] .. n
  if redis.call("exists", key) == 0 then
    local last = redis.call("get", key .. ":released")
    if last and tonumber(last) > tonumber(ARGV[5]) then
      -- passed over
    elseif last or tonumber(ARGV[4]) == 0 then
      redis.call("del", key .. ":released")
      redis.call("set", key, ARGV[1], "px", ARGV[2])
      return {n, tonumber(last or 0)}
    elseif claim < 0 then
      claim = n
    end
  end
end
if claim >= 0 then
  redis.call("set", KEYS[1] .. claim, "new/" .. ARGV[1], "px", ARGV[2])
  return {claim, -1}
end
return {-1, 0}`)
	confirmScript = redis.NewScript(`
if redis.call("get", KEYS[1]) ~= "new/" .. ARGV[1] then return 0 end
redis.call("set", KEYS[1], ARGV[1], "px", ARGV[2])
return 1`)
	renewScript = redis.NewScript(`
local held = redis.call("get", KEYS[1])
if held == ARGV[1] then redis.call("pexpire", KEYS[1], ARGV[2]) return 1 end
if held and string.sub(held, 1, 4) ~= "new/" then return 0 end
redis.call("del", KEYS[1] .. ":released")
redis.call("set", KEYS[1], ARGV[1], "px", ARGV[2])
return 2`)
	releaseScript = redis.NewScript(`
if redis.call("get", KEYS[1]) ~= ARGV[1] then return 0 end
redis.call("del", KEYS[1])
redis.call("set", KEYS[1] .. ":released", ARGV[2], "px", ARGV[3])
return 1`)
)

func randomToken() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

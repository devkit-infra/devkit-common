package hertzx

import (
	"context"
	"errors"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"

	"github.com/devkit-infra/devkit-common/devroute"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// Guard is the middleware of the `guard:` section (New installs it): a
// request deadline, and request-rate limits per client IP, both for the
// whole service (guard.rate.per_ip) and per route (`// @limit 10/m` in the
// IDL, written to the OpenAPI document as x-rate-limit), and the request
// body size: guard.max_body_bytes, or the route's own `// @maxbody 512k`
// (x-max-body). The server refuses a body above the largest of them before
// reading it (New and SetSpec set that option); the guard refuses a body
// above its route's limit with 413 and code 1001.
//
// Counting is a fixed window per key in Redis when the service has it
// (shared by the replicas: "rl:<service>:ip:<ip>:<window>"), in memory
// otherwise (per replica; a warning says so at start). Over the limit is
// 429 with code 1008 and Retry-After. The limits run before the login
// check on purpose: a password-guessing client never reaches it.
//
// Guard 是 `guard:` 段的中间件（New 自动装）：每个请求的截止时间，按客户端 IP 的频率上限——
// 整个服务一个（guard.rate.per_ip），每条接口可再加一个（IDL 里 `// @limit 10/m`）；请求体大小：
// guard.max_body_bytes，个别接口用 IDL 里的 `// @maxbody 512k` 放大。超过其中最大值的请求体服务器
// 读之前就拒（New 和 SetSpec 设的服务器选项），超过本接口上限的由 Guard 回 413、code 1001。有 Redis 时各副本共用计数，没有就
// 每副本各算。超限回 429、code 1008、带 Retry-After。限流在登录校验之前：猜密码的请求到不了那一步。
func Guard(h *server.Hertz, cfg kitexx.GuardConfig, rdb *redis.Client, service string, debug ...time.Duration) app.HandlerFunc {
	g := &guard{cfg: cfg, rdb: rdb, service: service, h: h, local: map[string]*window{}}
	if len(debug) > 0 {
		g.debug = debug[0]
	}
	if rdb == nil {
		zlog.Warn("guard: no redis; request-rate limits count per replica, not across them")
	}
	return g.handle
}

const (
	localLimiterMaxKeys = 10000
	guardRedisTimeout   = 150 * time.Millisecond
	guardRedisCooldown  = 5 * time.Second
)

type guard struct {
	// debug replaces the request timeout of a tagged request; 0 = never.
	debug   time.Duration
	cfg     kitexx.GuardConfig
	rdb     *redis.Client
	service string
	h       *server.Hertz

	once   sync.Once
	routes map[string]kitexx.Rate // "METHOD /path" -> @limit
	bodies map[string]int         // "METHOD /path" -> @maxbody, bytes

	redisSkipUntil atomic.Int64 // unix nano until which a failing Redis is skipped
	redisProbing   atomic.Bool  // bounds raw-client timeout wrapper to one goroutine

	mu    sync.Mutex
	local map[string]*window
	prev  map[string]*window
}

type window struct {
	start time.Time
	n     int
}

func (g *guard) handle(ctx context.Context, c *app.RequestContext) {
	g.once.Do(func() { g.routes, g.bodies = RouteLimits(Spec(g.h)), RouteMaxBodies(Spec(g.h)) })
	rawPath := string(c.Path())
	routePath := openapiPath(c)
	routeKey := string(c.Method()) + " " + routePath
	if !isFrameworkPath(rawPath) && !isProbeRequest(c) {
		ipKey := rateLimitAddr(c.ClientIP())
		if r := g.cfg.PerIP(); !r.Off() {
			if retry := g.over(ctx, "ip:"+ipKey, r); retry > 0 {
				g.reject(ctx, c, "service", retry)
				return
			}
		}
		if r, ok := g.routes[routeKey]; ok && !r.Off() {
			if retry := g.over(ctx, "route:"+routePath+":"+ipKey, r); retry > 0 {
				g.reject(ctx, c, "route", retry)
				return
			}
		}
	}
	// after the counting: an oversized body costs the reading, so it uses up the client's rate like any request
	limit, ok := g.bodies[routeKey]
	if !ok {
		limit = g.cfg.MaxBody()
	}
	if n := len(c.Request.Body()); n > limit {
		metricsx.HTTPRequestsRejected.WithLabelValues("body_too_large").Inc()
		zlog.Ctx(ctx).Warn("request body too large", zlog.Int("bytes", int64(n)), zlog.Int("limit", int64(limit)), zlog.Str("client_ip", c.ClientIP()))
		c.AbortWithStatusJSON(413, map[string]any{"code": kitexx.CodeBadParam, "msg": "请求内容过大"})
		return
	}
	timeout := g.cfg.RequestTimeout()
	if g.debug > 0 && devroute.Active(devroute.Tags(ctx)) {
		timeout = g.debug // someone is on a breakpoint behind this request [takeover]
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c.Next(rctx)
	if errors.Is(rctx.Err(), context.DeadlineExceeded) && len(c.Response.Body()) == 0 {
		metricsx.HTTPRequestsRejected.WithLabelValues("timeout").Inc()
		zlog.Ctx(ctx).Warn("request timed out", zlog.Dur("timeout", timeout))
		c.AbortWithStatusJSON(504, map[string]any{"code": kitexx.CodeRequestTimeout, "msg": "处理超时，请稍后重试"})
	}
}

func (g *guard) reject(ctx context.Context, c *app.RequestContext, scope string, retry time.Duration) {
	metricsx.HTTPRequestsRejected.WithLabelValues("rate_limit").Inc()
	zlog.Ctx(ctx).Warn("rate limited", zlog.Str("scope", scope), zlog.Str("client_ip", c.ClientIP()))
	secs := int(retry.Seconds() + 0.999)
	if secs < 1 {
		secs = 1
	}
	c.Response.Header.Set("Retry-After", strconv.Itoa(secs))
	c.AbortWithStatusJSON(429, map[string]any{"code": kitexx.CodeTooManyRequests, "msg": "请求太频繁，请稍后再试"})
}

// rateLimitAddr normalizes an IP for rate-limit accounting: IPv4 addresses are
// counted individually, while IPv6 addresses are grouped by /64 prefix so one
// host allocation cannot supply unbounded distinct buckets.
func rateLimitAddr(raw string) string {
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		return raw
	}
	addr = addr.Unmap()
	if addr.Is6() {
		if p, err := addr.Prefix(64); err == nil {
			return p.Masked().Addr().String() + "/64"
		}
	}
	return addr.String()
}

// over counts one request against the key's window; the time until the
// window ends when the count is over the limit, 0 when within it.
func (g *guard) over(ctx context.Context, key string, r kitexx.Rate) time.Duration {
	now := time.Now()
	start := now.Truncate(r.Window)
	left := start.Add(r.Window).Sub(now)
	if g.rdb != nil && now.UnixNano() >= g.redisSkipUntil.Load() {
		rk := "rl:" + g.service + ":" + key + ":" + strconv.FormatInt(start.Unix(), 10)
		count, err := g.redisCount(ctx, rk, r.Window)
		if err == nil {
			if int(count) > r.N {
				return left
			}
			return 0
		}
		g.redisSkipUntil.Store(now.Add(guardRedisCooldown).UnixNano())
		zlog.Ctx(ctx).Warn("rate limit counter unavailable; counting locally", zlog.Err(err))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.local == nil {
		g.local = make(map[string]*window)
	}
	w := g.local[key]
	if w == nil && g.prev != nil {
		if pw := g.prev[key]; pw != nil && pw.start.Equal(start) {
			w = pw
			delete(g.prev, key)
			g.local[key] = w
		}
	}
	if w == nil || !w.start.Equal(start) {
		if len(g.local) >= localLimiterMaxKeys {
			g.prev = g.local
			g.local = make(map[string]*window, 1024)
		}
		w = &window{start: start}
		g.local[key] = w
	}
	w.n++
	if w.n > r.N {
		return left
	}
	return 0
}

func (g *guard) redisCount(ctx context.Context, rk string, window time.Duration) (int64, error) {
	rctx, cancel := context.WithTimeout(ctx, guardRedisTimeout)
	defer cancel()
	if g.rdb.Options().ContextTimeoutEnabled {
		pipe := g.rdb.Pipeline()
		incr := pipe.Incr(rctx, rk)
		pipe.PExpire(rctx, rk, window+time.Second)
		_, err := pipe.Exec(rctx)
		return incr.Val(), err
	}
	if !g.redisProbing.CompareAndSwap(false, true) {
		return 0, context.DeadlineExceeded
	}
	type result struct {
		n   int64
		err error
	}
	ch := make(chan result, 1)
	go func() {
		defer g.redisProbing.Store(false)
		pipe := g.rdb.Pipeline()
		incr := pipe.Incr(rctx, rk)
		pipe.PExpire(rctx, rk, window+time.Second)
		_, err := pipe.Exec(rctx)
		ch <- result{n: incr.Val(), err: err}
	}()
	select {
	case out := <-ch:
		return out.n, out.err
	case <-rctx.Done():
		return 0, rctx.Err()
	}
}

// RouteMaxBodies reads the x-max-body of every operation of the OpenAPI
// document (apidoc writes it from `// @maxbody`), keyed "METHOD /path", in
// bytes. A size it cannot read is left out with a warning: the route keeps
// guard.max_body_bytes, the smaller limit.
func RouteMaxBodies(spec []byte) map[string]int {
	out := map[string]int{}
	if len(spec) == 0 {
		return out
	}
	var doc struct {
		Paths map[string]map[string]struct {
			MaxBody string `yaml:"x-max-body"`
		} `yaml:"paths"`
	}
	if yaml.Unmarshal(spec, &doc) != nil {
		return out
	}
	for path, ops := range doc.Paths {
		for method, op := range ops {
			if op.MaxBody == "" {
				continue
			}
			n, err := kitexx.ParseSize(op.MaxBody)
			if err != nil {
				zlog.Warn("bad @maxbody in the IDL; ignored", zlog.Str("path", path), zlog.Str("size", op.MaxBody), zlog.Err(err))
				continue
			}
			out[strings.ToUpper(method)+" "+path] = n
		}
	}
	return out
}

// RouteLimits reads the x-rate-limit of every operation of the OpenAPI
// document (apidoc writes it from `// @limit`), keyed "METHOD /path".
func RouteLimits(spec []byte) map[string]kitexx.Rate {
	out := map[string]kitexx.Rate{}
	if len(spec) == 0 {
		return out
	}
	var doc struct {
		Paths map[string]map[string]struct {
			Limit string `yaml:"x-rate-limit"`
		} `yaml:"paths"`
	}
	if yaml.Unmarshal(spec, &doc) != nil {
		return out
	}
	for path, ops := range doc.Paths {
		for method, op := range ops {
			if op.Limit == "" {
				continue
			}
			r, err := kitexx.ParseRate(op.Limit)
			if err != nil {
				zlog.Warn("bad @limit in the IDL; ignored", zlog.Str("path", path), zlog.Str("limit", op.Limit), zlog.Err(err))
				continue
			}
			out[strings.ToUpper(method)+" "+path] = r
		}
	}
	return out
}

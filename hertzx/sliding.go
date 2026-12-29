package hertzx

import (
	"context"
	"errors"
	"strconv"

	"github.com/cloudwego/hertz/pkg/app"

	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/redisx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// SlidingLimitKey returns the dimensions to limit a request by. Use verified
// identity from ctx; do not trust a tenant or user id sent by the client.
type SlidingLimitKey func(ctx context.Context, c *app.RequestContext) ([]string, error)

// ErrSlidingLimitUnauthenticated makes SlidingLimit answer 401.
var ErrSlidingLimitUnauthenticated = errors.New("hertzx: sliding limit needs a logged-in user")

// ErrSlidingLimitTenantMissing makes SlidingLimit answer 500: dynamic tenants
// are on, but the request has no tenant, usually because the tenant
// middleware is missing or runs later.
var ErrSlidingLimitTenantMissing = errors.New("hertzx: sliding limit needs a tenant")

const slidingLimitResultKey = "hertzx.sliding_limit_result"

// SlidingLimitUser limits by tenant, realm and logged-in user. Install the
// middleware after RequireLogin.
func SlidingLimitUser(ctx context.Context, _ *app.RequestContext) ([]string, error) {
	uid, ok := kitexx.UID(ctx)
	if !ok {
		return nil, ErrSlidingLimitUnauthenticated
	}
	tenant := kitexx.TenantID(ctx)
	if kitexx.DynamicTenants() && tenant == "" {
		return nil, ErrSlidingLimitTenantMissing
	}
	return []string{tenant, string(kitexx.Realm(ctx)), strconv.FormatInt(uid, 10)}, nil
}

// SlidingLimit is route middleware that applies limiter in addition to the
// per-IP limits of Guard. Over the limit is 429 with code 1008 and
// Retry-After. When Redis fails, a fail-closed limiter answers 503 with code
// 5001; a fail-open limiter lets the request through. Chain several
// SlidingLimit middlewares to enforce several limits on one route.
func SlidingLimit(limiter *redisx.SlidingLimiter, key SlidingLimitKey) (app.HandlerFunc, error) {
	if limiter == nil {
		return nil, errors.New("hertzx: SlidingLimit needs a limiter")
	}
	if key == nil {
		return nil, errors.New("hertzx: SlidingLimit needs a key function")
	}
	return func(ctx context.Context, c *app.RequestContext) {
		dimensions, err := key(ctx, c)
		if err != nil {
			if errors.Is(err, ErrSlidingLimitUnauthenticated) {
				c.AbortWithStatusJSON(401, map[string]any{"code": CodeUnauthenticated, "msg": "未登录"})
				return
			}
			if errors.Is(err, ErrSlidingLimitTenantMissing) {
				zlog.Ctx(ctx).Error("sliding limit: request has no tenant; install the tenant middleware before SlidingLimit", zlog.Err(err))
				c.AbortWithStatusJSON(500, map[string]any{"code": 5000, "msg": "服务器内部错误"})
				return
			}
			c.AbortWithStatusJSON(400, map[string]any{"code": kitexx.CodeBadParam, "msg": "请求参数错误"})
			return
		}
		res, err := limiter.Allow(ctx, dimensions...)
		c.Set(slidingLimitResultKey, res)
		if err != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				// 499 records that the client closed the request.
				c.AbortWithStatus(499)
				return
			}
			if errors.Is(err, redisx.ErrSlidingLimiterUnavailable) || ctx.Err() != nil {
				c.Response.Header.Set("Retry-After", "1")
				c.AbortWithStatusJSON(503, map[string]any{"code": 5001, "msg": "服务暂不可用，请稍后重试"})
				return
			}
			c.AbortWithStatusJSON(400, map[string]any{"code": kitexx.CodeBadParam, "msg": "请求参数错误"})
			return
		}
		if !res.Degraded {
			c.Response.Header.Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
			c.Response.Header.Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
		}
		if !res.Allowed {
			metricsx.HTTPRequestsRejected.WithLabelValues("rate_limit").Inc()
			if limiter.AllowRejectionLog() {
				zlog.Ctx(ctx).Warn("sliding limit: rate limited",
					zlog.Str("limiter", limiter.Name()),
					zlog.Str("route", c.FullPath()),
					zlog.Int("retry_after", res.RetryAfterSeconds))
			}
			c.Response.Header.Set("Retry-After", strconv.Itoa(res.RetryAfterSeconds))
			c.AbortWithStatusJSON(429, map[string]any{"code": kitexx.CodeTooManyRequests, "msg": "请求太频繁，请稍后再试"})
			return
		}
		c.Next(ctx)
	}, nil
}

// SlidingLimitResult returns the decision of the most recent SlidingLimit
// middleware of this request.
func SlidingLimitResult(c *app.RequestContext) (redisx.SlidingLimitResult, bool) {
	v, ok := c.Get(slidingLimitResultKey)
	if !ok {
		return redisx.SlidingLimitResult{}, false
	}
	res, ok := v.(redisx.SlidingLimitResult)
	return res, ok
}

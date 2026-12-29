package hertzx

import (
	"context"
	"errors"
	"sync"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/tenantx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// TenantResolver says which tenant an HTTP request is for, where each request
// names its tenant (tenant.mode: request). How a request names it is the
// project's: the host it came to, a path segment, an API key looked up in the
// project's own table. An error, or an id that is not a tenant id, refuses the
// request; the resolver itself decides which tenants exist.
//
// It runs before the login check, on a request nothing has vouched for yet:
// what it reads must be something the client cannot simply choose to be
// another tenant's (a header the client sets is not, unless an edge sets it).
// The login check then makes sure the token is that tenant's.
//
// TenantResolver 回答“这个 HTTP 请求是哪个租户的”（tenant.mode: request）。怎么看出来是项目的事：
// 请求到的域名、路径里的一段、在项目自己的表里查到的 API key。返回错误或不是合法租户 id 时请求被拒绝；
// 有哪些租户由 resolver 自己判断。
//
// 它在登录检查之前运行，这时请求还没有任何凭据：它读的东西不能是客户端随手就能改成别的租户的
// （客户端自己写的请求头不算，除非是边缘节点写的）。之后登录检查会确认令牌就是这个租户的。
type TenantResolver func(ctx context.Context, c *app.RequestContext) (string, error)

var tenantResolvers sync.Map // *server.Hertz -> TenantResolver

// tenantCtxKey is where the tenant is left for the request log, which runs
// before and logs after.
const tenantCtxKey = "hertzx.tenant"

// Tenants gives the server its resolver. Call it in app.Setup; with
// tenant.mode request the server does not start without one. The framework's
// own paths (/ping, /docs, /openapi.*) are served without a tenant.
func Tenants(h *server.Hertz, resolve TenantResolver) {
	if resolve == nil {
		panic("hertzx: Tenants needs a resolver")
	}
	tenantResolvers.Store(h, resolve)
}

// errNoTenantResolver is what Run and Serve return for tenant.mode request
// without a resolver.
var errNoTenantResolver = errors.New("hertzx: tenant.mode is request and the server has no tenant resolver: call hertzx.Tenants(h, resolver) in app.Setup, with the function that says which tenant a request is for")

func checkTenantResolver(h *server.Hertz, cfg kitexx.Config) error {
	if !cfg.Tenant.PerRequest() {
		return nil
	}
	if _, ok := tenantResolvers.Load(h); !ok {
		return errNoTenantResolver
	}
	return nil
}

// tenantEntry is the middleware New installs for tenant.mode request: after
// the guard (a request for no tenant is still rate limited) and before
// everything that depends on whose the request is, the login check first.
func tenantEntry(h *server.Hertz) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		if isFrameworkPath(string(c.Path())) {
			c.Next(ctx)
			return
		}
		v, ok := tenantResolvers.Load(h)
		if !ok { // Run refuses to start like this; a server driven by a test can get here
			zlog.Ctx(ctx).Error("request refused: no tenant resolver", zlog.Err(errNoTenantResolver))
			c.AbortWithStatusJSON(500, map[string]any{"code": CodeUpstream, "msg": "服务暂不可用，请稍后重试"})
			return
		}
		id, err := v.(TenantResolver)(ctx, c)
		if err == nil && !tenantx.Valid(id) {
			err = tenantx.ErrInvalid
		}
		if err != nil {
			zlog.Ctx(ctx).Warn("request for no tenant refused", zlog.Err(err), zlog.Str("host", string(c.Host())))
			c.AbortWithStatusJSON(400, map[string]any{"code": kitexx.CodeBadParam, "msg": "无法识别租户"})
			return
		}
		ctx, _ = tenantx.With(ctx, id)
		ctx = zlog.CtxWith(ctx, zlog.Str("tenant", id))
		c.Set(tenantCtxKey, id)
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("tenant.id", id))
		c.Next(ctx)
	}
}

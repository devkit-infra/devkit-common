package hertzx

import (
	"context"

	"github.com/cloudwego/hertz/pkg/app"

	"github.com/devkit-infra/devkit-common/kitexx"
)

// Tenant resolves the tenant of every request from its Host header alone.
// New installs it when tenant.dynamic is on. Body, query and forwarded
// headers never select a tenant.
func Tenant(rt *kitexx.Runtime) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		if isProbeRequest(c) {
			c.Next(ctx)
			return
		}
		id, status := rt.ResolveTenant(string(c.Request.Header.Host()))
		switch status {
		case 0:
			c.Next(kitexx.HTTPTenantContext(ctx, id))
		case 503:
			c.AbortWithStatusJSON(503, map[string]any{"code": 5001, "msg": "租户配置暂不可用，请稍后重试"})
		default:
			c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "未知域名"})
		}
	}
}

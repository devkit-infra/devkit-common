package hertzx

import (
	"context"
	"net"
	"strings"

	"github.com/cloudwego/hertz/pkg/app"

	"github.com/devkit-infra/devkit-common/kitexx"
)

// Tenant resolves the tenant of every request from its Host header alone
// (or from tenant.admin_hosts on an admin gateway, or via client.edges on
// configured tenant.edge_routes). New installs it when tenant.dynamic is on.
// Body, query and forwarded headers never select a tenant.
func Tenant(rt *kitexx.Runtime) app.HandlerFunc {
	var trusted []*net.IPNet
	var edges *kitexx.EdgeSet
	if rt != nil {
		if t, err := rt.Config.Client.Trusted(); err == nil {
			trusted = t
		}
		if e, err := rt.Config.Client.EdgeSet(); err == nil {
			edges = e
		}
	}
	return tenantMiddleware(rt, trusted, edges)
}

func tenantMiddleware(rt *kitexx.Runtime, trusted []*net.IPNet, edges *kitexx.EdgeSet) app.HandlerFunc {
	forwarded := forwardedIP(trusted)
	var edgeRoutes []kitexx.TenantEdgeRoute
	if rt != nil {
		edgeRoutes = rt.Config.Tenant.EdgeRoutes
	}
	return func(ctx context.Context, c *app.RequestContext) {
		if isProbeRequest(c) {
			c.Next(ctx)
			return
		}
		if route, ok := matchEdgeRoute(string(c.Path()), edgeRoutes); ok {
			if !edges.Enabled() {
				c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "请求未经平台入口"})
				return
			}
			r := edgeOf(c, edges, forwarded)
			if r.ip == "" {
				c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "请求未经平台入口"})
				return
			}
			if route.TenantHeader == "" {
				c.Next(kitexx.TenantlessContext(ctx))
				return
			}
			vals := c.Request.Header.PeekAll(route.TenantHeader)
			if len(vals) != 1 {
				c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "未知租户"})
				return
			}
			id := strings.TrimSpace(string(vals[0]))
			switch rt.CheckTenant(id) {
			case 0:
				c.Next(kitexx.HTTPTenantContext(ctx, id))
			case 503:
				c.AbortWithStatusJSON(503, map[string]any{"code": 5001, "msg": "租户配置暂不可用，请稍后重试"})
			default:
				c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "未知租户"})
			}
			return
		}
		if rt != nil && rt.IsAdminGateway() {
			id, ok := rt.ResolveAdminHost(string(c.Request.Header.Host()))
			if !ok {
				c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "未知域名"})
				return
			}
			c.Next(kitexx.HTTPTenantContext(ctx, id))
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

func matchEdgeRoute(path string, routes []kitexx.TenantEdgeRoute) (kitexx.TenantEdgeRoute, bool) {
	for _, r := range routes {
		if path == r.PathPrefix {
			return r, true
		}
		if strings.HasSuffix(r.PathPrefix, "/") {
			if strings.HasPrefix(path, r.PathPrefix) {
				return r, true
			}
		} else if strings.HasPrefix(path, r.PathPrefix+"/") {
			return r, true
		}
	}
	return kitexx.TenantEdgeRoute{}, false
}

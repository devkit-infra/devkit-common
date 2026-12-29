package hertzx

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/kitexx"
)

func TestAdminGatewayHostIsolationAndDynamicCORS(t *testing.T) {
	dir := t.TempDir()
	// Exercise ParseLocal with all new tenant.* fields present in local.yaml.
	localYAML := `tenant:
  dynamic: true
  admin_tenant: platform
  admin_hosts:
    - admin.example.com
  edge_routes:
    - path_prefix: /internal/media/key
  domains:
    a.example.com: tenant_a
    b.example.com: tenant_b
`
	if err := os.WriteFile(filepath.Join(dir, "local.yaml"), []byte(localYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)

	rt := healthRuntime(t, func(cfg *Config) {
		cfg.Tenant.Dynamic = true
		cfg.Tenant.AdminHosts = []string{"admin.example.com"}
		cfg.CORS.Enabled = true
		cfg.CORS.AllowTenantDomains = true
	})
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	h.GET("/admin/ping", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, kitexx.TenantID(ctx))
	})

	// Admin host succeeds and binds to platform tenant.
	w := ut.PerformRequest(h.Engine, "GET", "/admin/ping", nil,
		ut.Header{Key: "Host", Value: "Admin.Example.COM:8443"},
		ut.Header{Key: "Origin", Value: "https://admin.example.com"})
	if w.Code != 200 || w.Body.String() != kitexx.DefaultAdminTenant {
		t.Fatalf("admin host: code=%d body=%q", w.Code, w.Body.String())
	}
	if got := string(w.Header().Peek("Access-Control-Allow-Origin")); got != "https://admin.example.com" {
		t.Fatalf("admin CORS origin=%q", got)
	}

	// Consumer host is refused on admin gateway even though it exists in tenant-domains.
	w = ut.PerformRequest(h.Engine, "GET", "/admin/ping", nil,
		ut.Header{Key: "Host", Value: "a.example.com"})
	if w.Code != 403 {
		t.Fatalf("consumer host on admin gateway: code=%d", w.Code)
	}

	// Emptying consumer brand domains does not lock admins out of the admin gateway.
	_ = tenantx.Current().Apply(nil, tenantx.ErrEmpty)
	w = ut.PerformRequest(h.Engine, "GET", "/admin/ping", nil,
		ut.Header{Key: "Host", Value: "admin.example.com"})
	if w.Code != 200 || w.Body.String() != kitexx.DefaultAdminTenant {
		t.Fatalf("admin host with empty consumer mapping: code=%d body=%q", w.Code, w.Body.String())
	}
}

func TestEdgeRoutesAndDynamicConsumerCORS(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "local.yaml"), []byte(gatewayTenants), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)

	// edge_routes without client.edges must fail fast.
	badRT := healthRuntime(t, func(cfg *Config) {
		cfg.Tenant.Dynamic = true
		cfg.Tenant.EdgeRoutes = []kitexx.TenantEdgeRoute{{PathPrefix: "/internal/media/key"}}
	})
	if _, err := New(badRT); err == nil {
		t.Fatal("expected New to fail when edge_routes is set without client.edges")
	}

	const keyNew = "edge-secret-new-1234567890"
	const keyOld = "edge-secret-old-1234567890"
	rt := healthRuntime(t, func(cfg *Config) {
		cfg.Tenant.Dynamic = true
		cfg.Tenant.EdgeRoutes = []kitexx.TenantEdgeRoute{
			{PathPrefix: "/internal/media/key"},
			{PathPrefix: "/internal/tenant-key/", TenantHeader: "X-Edge-Tenant"},
		}
		cfg.Client.Edges = kitexx.EdgesConfig{
			List: []kitexx.EdgeConfig{{
				Name: "cloudflare",
				Keys: []string{keyNew, keyOld},
			}},
		}
		cfg.CORS.Enabled = true
		cfg.CORS.AllowTenantDomains = true
	})
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	h.GET("/internal/media/key/123", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, "tenant="+kitexx.TenantID(ctx)+",ip="+c.ClientIP())
	})
	h.GET("/internal/media/keyboard", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, "kb")
	})
	h.GET("/internal/tenant-key/456", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, kitexx.TenantID(ctx))
	})
	h.GET("/api/v1/home", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, kitexx.TenantID(ctx))
	})

	// Shared key route with unknown Host + valid edge key (both new and old keys) succeeds and uses real client IP.
	for _, k := range []string{keyNew, keyOld} {
		w := ut.PerformRequest(h.Engine, "GET", "/internal/media/key/123", nil,
			ut.Header{Key: "Host", Value: "key-origin.internal"},
			ut.Header{Key: "X-CDN-Key", Value: k},
			ut.Header{Key: "X-CDN-Client-IP", Value: "203.0.113.55"})
		if w.Code != 200 || w.Body.String() != "tenant=,ip=203.0.113.55" {
			t.Fatalf("edge shared key route (%s): code=%d body=%q", k, w.Code, w.Body.String())
		}
	}

	// Missing or bad edge key is refused.
	w := ut.PerformRequest(h.Engine, "GET", "/internal/media/key/123", nil,
		ut.Header{Key: "Host", Value: "key-origin.internal"})
	if w.Code != 403 {
		t.Fatalf("missing edge key: code=%d", w.Code)
	}

	// Prefix boundary check: /internal/media/keyboard must NOT match /internal/media/key.
	w = ut.PerformRequest(h.Engine, "GET", "/internal/media/keyboard", nil,
		ut.Header{Key: "Host", Value: "key-origin.internal"},
		ut.Header{Key: "X-CDN-Key", Value: keyNew},
		ut.Header{Key: "X-CDN-Client-IP", Value: "203.0.113.55"})
	if w.Code != 403 {
		t.Fatalf("prefix boundary bypass: code=%d", w.Code)
	}

	// Edge route with TenantHeader resolves and validates the tenant.
	w = ut.PerformRequest(h.Engine, "GET", "/internal/tenant-key/456", nil,
		ut.Header{Key: "Host", Value: "key-origin.internal"},
		ut.Header{Key: "X-CDN-Key", Value: keyNew},
		ut.Header{Key: "X-CDN-Client-IP", Value: "203.0.113.55"},
		ut.Header{Key: "X-Edge-Tenant", Value: "tenant_b"})
	if w.Code != 200 || w.Body.String() != "tenant_b" {
		t.Fatalf("edge tenant route: code=%d body=%q", w.Code, w.Body.String())
	}

	w = ut.PerformRequest(h.Engine, "GET", "/internal/tenant-key/456", nil,
		ut.Header{Key: "Host", Value: "key-origin.internal"},
		ut.Header{Key: "X-CDN-Key", Value: keyNew},
		ut.Header{Key: "X-CDN-Client-IP", Value: "203.0.113.55"},
		ut.Header{Key: "X-Edge-Tenant", Value: "tenant_unknown"})
	if w.Code != 403 {
		t.Fatalf("edge route unknown tenant: code=%d", w.Code)
	}

	// Dynamic CORS tracks tenant-domains updates in real time.
	w = ut.PerformRequest(h.Engine, "GET", "/api/v1/home", nil,
		ut.Header{Key: "Host", Value: "a.example.com"},
		ut.Header{Key: "Origin", Value: "https://b.example.com"})
	if w.Code != 200 || string(w.Header().Peek("Access-Control-Allow-Origin")) != "https://b.example.com" {
		t.Fatalf("dynamic CORS allowed tenant origin: code=%d origin=%q", w.Code, w.Header().Peek("Access-Control-Allow-Origin"))
	}

	w = ut.PerformRequest(h.Engine, "GET", "/api/v1/home", nil,
		ut.Header{Key: "Host", Value: "a.example.com"},
		ut.Header{Key: "Origin", Value: "https://evil.example.com"})
	if w.Code != 403 {
		t.Fatalf("dynamic CORS refused unknown origin: code=%d", w.Code)
	}

	snap, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n  backup.example.com: tenant_a\n")
	if err != nil {
		t.Fatal(err)
	}
	_ = tenantx.Current().Apply(snap, nil)
	w = ut.PerformRequest(h.Engine, "GET", "/api/v1/home", nil,
		ut.Header{Key: "Host", Value: "a.example.com"},
		ut.Header{Key: "Origin", Value: "https://backup.example.com"})
	if w.Code != 200 || string(w.Header().Peek("Access-Control-Allow-Origin")) != "https://backup.example.com" {
		t.Fatalf("dynamic CORS hot-added domain: code=%d origin=%q", w.Code, w.Header().Peek("Access-Control-Allow-Origin"))
	}

	// Standalone public Tenant(rt) must also resolve edges for edge_routes.
	standalone := server.New(server.WithDisablePrintRoute(true))
	standalone.Use(Tenant(rt))
	standalone.GET("/internal/media/key/999", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, "ok:"+kitexx.TenantID(ctx))
	})
	w = ut.PerformRequest(standalone.Engine, "GET", "/internal/media/key/999", nil,
		ut.Header{Key: "Host", Value: "key-origin.internal"},
		ut.Header{Key: "X-CDN-Key", Value: keyNew},
		ut.Header{Key: "X-CDN-Client-IP", Value: "203.0.113.77"})
	if w.Code != 200 || w.Body.String() != "ok:" {
		t.Fatalf("standalone Tenant(rt) edge_route: code=%d body=%q", w.Code, w.Body.String())
	}
	w = ut.PerformRequest(standalone.Engine, "GET", "/internal/media/key/999", nil,
		ut.Header{Key: "Host", Value: "key-origin.internal"})
	if w.Code != 403 {
		t.Fatalf("standalone Tenant(rt) missing edge key: code=%d", w.Code)
	}
}

func TestEdgeRouteGuardRateLimitsByRealClientIP(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "local.yaml"), []byte(gatewayTenants), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)

	const edgeKey = "edge-secret-guard-1234567890"
	r, err := kitexx.ParseRate("2/m")
	if err != nil {
		t.Fatal(err)
	}
	rt := healthRuntime(t, func(cfg *Config) {
		cfg.Tenant.Dynamic = true
		cfg.Tenant.EdgeRoutes = []kitexx.TenantEdgeRoute{{PathPrefix: "/internal/media/key"}}
		cfg.Client.Edges = kitexx.EdgesConfig{
			List: []kitexx.EdgeConfig{{Name: "cloudflare", Keys: []string{edgeKey}}},
		}
		cfg.Guard.Rate.PerIP = r
	})
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	h.GET("/internal/media/key/1", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, c.ClientIP())
	})

	call := func(ip string) int {
		w := ut.PerformRequest(h.Engine, "GET", "/internal/media/key/1", nil,
			ut.Header{Key: "Host", Value: "key-origin.internal"},
			ut.Header{Key: "X-CDN-Key", Value: edgeKey},
			ut.Header{Key: "X-CDN-Client-IP", Value: ip})
		return w.Code
	}
	// Client IP 1: 2 allowed, 3rd hits 429.
	if c1, c2, c3 := call("198.51.100.1"), call("198.51.100.1"), call("198.51.100.1"); c1 != 200 || c2 != 200 || c3 != 429 {
		t.Fatalf("client1 rate limit: got %d,%d,%d want 200,200,429", c1, c2, c3)
	}
	// Client IP 2 arriving through the same CDN edge still has its own quota.
	if c := call("198.51.100.2"); c != 200 {
		t.Fatalf("client2 should not share rate limit bucket with client1: got %d", c)
	}
}

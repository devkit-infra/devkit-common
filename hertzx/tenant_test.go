package hertzx

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/tenantx"
)

// hostTenants is a project's resolver in the test: the host the request came
// to, as the edge in front of the gateway reports it.
func hostTenants(ctx context.Context, c *app.RequestContext) (string, error) {
	switch string(c.GetHeader("X-Edge-Host")) {
	case "a.example.com":
		return "tenant_a", nil
	case "b.example.com":
		return "tenant_b", nil
	case "bad.example.com":
		return "Not A Tenant", nil
	}
	return "", errors.New("no tenant for this host")
}

func TestTenantPerRequestAtTheGateway(t *testing.T) {
	rt := healthRuntime(t, func(cfg *Config) { cfg.Tenant.Mode = kitexx.TenantPerRequest })
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	h.GET("/whoami", func(ctx context.Context, c *app.RequestContext) { c.String(200, tenantx.ID(ctx)) })
	h.GET("/ping", func(ctx context.Context, c *app.RequestContext) { c.String(200, "pong:"+tenantx.ID(ctx)) })
	call := func(path, host string) *ut.ResponseRecorder {
		return ut.PerformRequest(h.Engine, "GET", path, nil, ut.Header{Key: "X-Edge-Host", Value: host})
	}

	// Without a resolver the server does not start, and a request that reaches it anyway is not served as nobody's.
	if err := checkTenantResolver(h, rt.Config); !errors.Is(err, errNoTenantResolver) {
		t.Fatalf("start without a resolver: %v", err)
	}
	if w := call("/whoami", "a.example.com"); w.Code != 500 {
		t.Fatalf("a request without a resolver: %d %s", w.Code, w.Body.String())
	}

	Tenants(h, hostTenants)
	if err := checkTenantResolver(h, rt.Config); err != nil {
		t.Fatal(err)
	}
	for host, want := range map[string]string{"a.example.com": "tenant_a", "b.example.com": "tenant_b"} {
		if w := call("/whoami", host); w.Code != 200 || w.Body.String() != want {
			t.Errorf("%s: %d %q, want %q", host, w.Code, w.Body.String(), want)
		}
	}
	// A host of no tenant, and a resolver's answer that is not a tenant id: refused with 1001.
	for _, host := range []string{"unknown.example.com", "bad.example.com"} {
		w := call("/whoami", host)
		if w.Code != 400 || !strings.Contains(w.Body.String(), `"code":1001`) {
			t.Errorf("%s: %d %s", host, w.Code, w.Body.String())
		}
	}
	// The framework's own paths are served without a tenant.
	if w := call("/ping", "unknown.example.com"); w.Code != 200 || w.Body.String() != "pong:" {
		t.Errorf("/ping: %d %q", w.Code, w.Body.String())
	}
}

// One tenant, one deployment: no resolver, no tenant, as before.
func TestNoTenantEntryPerDeployment(t *testing.T) {
	rt := healthRuntime(t, nil)
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkTenantResolver(h, rt.Config); err != nil {
		t.Fatalf("mode deployment asked for a resolver: %v", err)
	}
	h.GET("/whoami", func(ctx context.Context, c *app.RequestContext) { c.String(200, "tenant:"+tenantx.ID(ctx)) })
	if w := ut.PerformRequest(h.Engine, "GET", "/whoami", nil, ut.Header{Key: "X-Edge-Host", Value: "a.example.com"}); w.Code != 200 || w.Body.String() != "tenant:" {
		t.Fatalf("%d %q", w.Code, w.Body.String())
	}
	if _, err := New(healthRuntime(t, func(cfg *Config) { cfg.Tenant.Mode = "shared" })); err == nil {
		t.Fatal("an unknown tenant.mode was accepted")
	}
}

// The login check comes after the tenant: a token is a login at its own tenant only.
func TestLoginIsOfTheRequestsTenant(t *testing.T) {
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { rdb.Close() })
	auth := authx.Config{Enabled: true, Issuer: "shop", Secret: "0123456789abcdef0123456789abcdef", Realm: authx.RealmMember}
	iss, err := authx.NewIssuer(auth, rdb)
	if err != nil {
		t.Fatal(err)
	}
	ver, err := authx.NewVerifier(auth, rdb)
	if err != nil {
		t.Fatal(err)
	}
	rt := healthRuntime(t, func(cfg *Config) { cfg.Tenant.Mode = kitexx.TenantPerRequest })
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	Tenants(h, hostTenants)
	RequireLogin(h, ver, nil)
	h.GET("/me", func(ctx context.Context, c *app.RequestContext) {
		uid, _ := kitexx.UID(ctx)
		c.String(200, tenantx.ID(ctx)+":"+itoa(uid))
	})

	a, _ := tenantx.With(context.Background(), "tenant_a")
	tok, err := iss.Login(a, authx.RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	call := func(host string) *ut.ResponseRecorder {
		return ut.PerformRequest(h.Engine, "GET", "/me", nil, ut.Header{Key: "X-Edge-Host", Value: host}, ut.Header{Key: "Authorization", Value: "Bearer " + tok.AccessToken})
	}
	if w := call("a.example.com"); w.Code != 200 || w.Body.String() != "tenant_a:7" {
		t.Fatalf("tenant_a's login at tenant_a: %d %q", w.Code, w.Body.String())
	}
	if w := call("b.example.com"); w.Code != 401 || !strings.Contains(w.Body.String(), `"code":1004`) {
		t.Fatalf("tenant_a's login at tenant_b: %d %s", w.Code, w.Body.String())
	}
}

// Two tenants number their users independently: uid 7 of one must not be
// given the permission points of uid 7 of the other.
func TestPermissionCacheIsPerTenant(t *testing.T) {
	loads := map[string]int{}
	c := &PermissionCache{entries: map[string]permEntry{}, ttl: 1e12, load: func(ctx context.Context, id authx.Identity) ([]string, error) {
		loads[id.Tenant]++
		return []string{"points-of-" + id.Tenant}, nil
	}}
	ctx := context.Background()
	for _, tenant := range []string{"tenant_a", "tenant_b", "", "tenant_a"} {
		got, err := c.Points(ctx, authx.Identity{Tenant: tenant, Realm: authx.RealmAdmin, UID: 7})
		if err != nil || len(got) != 1 || got[0] != "points-of-"+tenant {
			t.Fatalf("%q: %v %v", tenant, got, err)
		}
	}
	if loads["tenant_a"] != 1 || loads["tenant_b"] != 1 || loads[""] != 1 {
		t.Fatalf("loads: %v, want one per tenant", loads)
	}
	// Invalidate takes no tenant: it forgets that uid of that realm everywhere.
	c.Invalidate(authx.RealmAdmin, 7)
	if len(c.entries) != 0 {
		t.Fatalf("after Invalidate: %d entries left", len(c.entries))
	}
}

func TestSlidingLimitUserIsPerTenant(t *testing.T) {
	t.Setenv(kitexx.TenantEnv, "deployment_tenant")
	login := kitexx.WithIdentity(context.Background(), authx.Identity{Realm: authx.RealmMember, UID: 7})
	dims, err := SlidingLimitUser(login, nil)
	if err != nil || len(dims) != 3 || dims[0] != "deployment_tenant" {
		t.Fatalf("one tenant, one deployment: %v %v", dims, err)
	}
	a, _ := tenantx.With(login, "tenant_a")
	if dims, err := SlidingLimitUser(a, nil); err != nil || dims[0] != "tenant_a" || dims[2] != "7" {
		t.Fatalf("the request's tenant: %v %v", dims, err)
	}
}

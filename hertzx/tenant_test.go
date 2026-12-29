package hertzx

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/kitexx"
)

const gatewayTenants = "tenant:\n  dynamic: true\n  domains:\n    a.example.com: tenant_a\n    b.example.com: tenant_b\n"

func TestDynamicTenantGateway(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "local.yaml")
	if err := os.WriteFile(path, []byte(gatewayTenants), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)
	rt := healthRuntime(t, func(cfg *Config) { cfg.Tenant.Dynamic = true })
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	priv, pub, err := authx.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := authx.NewIssuer(authx.Config{Enabled: true, Issuer: "shop", PrivateKey: priv}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	ver, err := authx.NewVerifier(authx.Config{Enabled: true, Issuer: "shop", PublicKeys: []string{pub}, Realm: authx.RealmMember}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	RequireLogin(h, ver, nil, "/public")
	handler := func(ctx context.Context, c *app.RequestContext) { c.String(200, kitexx.TenantID(ctx)) }
	h.POST("/public", handler)
	h.POST("/private", handler)
	rt.Health().MarkReady()

	request := func(method, url, host, token string, extra ...ut.Header) *ut.ResponseRecorder {
		body := `{"tenant_id":"tenant_b"}`
		headers := append([]ut.Header{{Key: "Host", Value: host}, {Key: "Content-Type", Value: "application/json"}}, extra...)
		if token != "" {
			headers = append(headers, ut.Header{Key: "Authorization", Value: "Bearer " + token})
		}
		return ut.PerformRequest(h.Engine, method, url, &ut.Body{Body: strings.NewReader(body), Len: len(body)}, headers...)
	}
	expect := func(name string, w *ut.ResponseRecorder, code int, body string) {
		t.Helper()
		if w.Code != code || (body != "" && w.Body.String() != body) {
			t.Errorf("%s: got %d %q, want %d %q", name, w.Code, w.Body.String(), code, body)
		}
	}

	spoof := []ut.Header{
		{Key: "X-Forwarded-Host", Value: "b.example.com"},
		{Key: "Forwarded", Value: "host=b.example.com"},
		{Key: "X-Tenant-Id", Value: "tenant_b"},
	}
	expect("normalized host", request("POST", "/public?tenant_id=tenant_b", "A.Example.COM.:8443", "", spoof...), 200, "tenant_a")
	expect("second tenant", request("POST", "/public", "b.example.com", ""), 200, "tenant_b")
	expect("unknown host", request("POST", "/public?tenant_id=tenant_b", "unknown.example.com", "", spoof...), 403, "")
	expect("missing host", request("POST", "/public", "", "", spoof...), 403, "")

	a := kitexx.HTTPTenantContext(context.Background(), "tenant_a")
	tokens, err := issuer.LoginTenant(a, "tenant_a", authx.RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	expect("matching token", request("POST", "/private", "a.example.com", tokens.AccessToken), 200, "tenant_a")
	expect("other tenant's token", request("POST", "/private", "b.example.com", tokens.AccessToken), 401, "")

	m := tenantx.Current()
	legacy, err := issuer.Login(context.Background(), authx.RealmMember, 8)
	if err == nil || legacy.AccessToken != "" {
		t.Error("issued a token without a tenant")
	}
	tenantx.Uninstall(m)
	legacy, err = issuer.Login(context.Background(), authx.RealmMember, 8)
	tenantx.Install(m)
	if err != nil {
		t.Fatal(err)
	}
	expect("token without tenant", request("POST", "/private", "a.example.com", legacy.AccessToken), 401, "")

	for _, p := range []string{"/healthz", "/readyz"} {
		expect(p, ut.PerformRequest(h.Engine, "GET", p, nil, ut.Header{Key: "Host", Value: "10.0.0.1:8080"}), 200, "")
	}

	_ = m.Apply(nil, tenantx.ErrEmpty)
	expect("empty mapping", request("POST", "/public", "a.example.com", ""), 503, "")
	expect("live while empty", ut.PerformRequest(h.Engine, "GET", "/healthz", nil), 200, "")
	expect("ready while empty", ut.PerformRequest(h.Engine, "GET", "/readyz", nil), 503, "")

	s, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n")
	if err != nil {
		t.Fatal(err)
	}
	_ = m.Apply(s, nil)
	expect("recovered", request("POST", "/public", "a.example.com", ""), 200, "tenant_a")
	expect("ready again", ut.PerformRequest(h.Engine, "GET", "/readyz", nil), 200, "")

	// The local file itself is watched.
	if err := os.WriteFile(path, []byte("tenant:\n  dynamic: true\n  domains:\n    c.example.com: tenant_c\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if w := request("POST", "/public", "c.example.com", ""); w.Code == 200 {
			expect("file reload", w, 200, "tenant_c")
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Error("local configuration change was not picked up")
}

func TestStaticTenantGateway(t *testing.T) {
	t.Setenv(kitexx.TenantEnv, "tenant_static")
	rt := healthRuntime(t, nil)
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	h.GET("/public", func(ctx context.Context, c *app.RequestContext) { c.String(200, kitexx.TenantID(ctx)) })
	w := ut.PerformRequest(h.Engine, "GET", "/public", nil, ut.Header{Key: "Host", Value: "any.example.com"})
	if w.Code != 200 || w.Body.String() != "tenant_static" {
		t.Fatalf("static gateway: %d %q", w.Code, w.Body.String())
	}
}

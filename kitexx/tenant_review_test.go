package kitexx

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type tenantReviewFixture struct {
	rt     *Runtime
	issuer *authx.Issuer
	pub    string
}

func newTenantReviewFixture(t *testing.T) tenantReviewFixture {
	t.Helper()
	clearIdentityEnv(t)
	priv, pub, err := authx.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	issuer, err := authx.NewIssuer(authx.Config{Enabled: true, Issuer: "shop", PrivateKey: priv}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n  b.example.com: tenant_b\n")
	if err != nil {
		t.Fatal(err)
	}
	m := tenantx.NewManager(snap)
	prev := tenantx.Current()
	tenantx.Install(m)
	t.Cleanup(func() { tenantx.Install(prev) })
	rt := &Runtime{tenants: &tenantRuntime{Manager: m}}
	rt.Config.Tenant.Dynamic = true
	rt.Config.Identity = IdentityConfig{Mode: IdentityEnforce, PublicKeys: []string{pub}, Issuer: "shop"}
	return tenantReviewFixture{rt: rt, issuer: issuer, pub: pub}
}

func (f tenantReviewFixture) user(t *testing.T, tenant string, realm authx.Realm) context.Context {
	t.Helper()
	ctx := tenantx.With(callerCtx("gateway", "Get"), tenant)
	tk, err := f.issuer.LoginTenant(ctx, tenant, realm, 7)
	if err != nil {
		t.Fatal(err)
	}
	checker, err := authx.NewTokenChecker([]string{f.pub}, "shop")
	if err != nil {
		t.Fatal(err)
	}
	id, err := checker.Check(tk.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	return WithToken(WithIdentity(ctx, id), tk.AccessToken)
}

func TestIdentityIssuerWhitespace(t *testing.T) {
	f := newTenantReviewFixture(t)
	ctx := f.user(t, "tenant_a", authx.RealmMember)
	for _, tc := range []struct{ configured, env string }{
		{" shop ", "other"},
		{"", "\tshop\n"},
		{"  ", " shop "},
	} {
		t.Setenv("AUTH_JWT_ISSUER", tc.env)
		cfg := IdentityConfig{Mode: IdentityEnforce, PublicKeys: []string{f.pub}, Issuer: tc.configured}
		if got := cfg.issuer(); got != "shop" {
			t.Fatalf("issuer(%q, %q) = %q", tc.configured, tc.env, got)
		}
		mw, err := IdentityCheck(cfg)
		if err != nil {
			t.Fatal(err)
		}
		called := false
		_ = mw(func(context.Context, any, any) error { called = true; return nil })(ctx, nil, nil)
		if !called {
			t.Errorf("identity check refused normalized issuer: %+v", tc)
		}
		f.rt.Config.Identity = cfg
		checker, err := tenantTokenChecker(f.rt.Config)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := checker.Check(Token(ctx)); err != nil {
			t.Errorf("tenant checker: %v", err)
		}
		f.rt.Config.Identity.Issuer = ""
		f.rt.Config.Auth = authx.Config{Enabled: true, Issuer: " shop "}
		if err := validateIdentityConfig(f.rt.Config); err != nil {
			t.Errorf("validate: %v", err)
		}
	}
	if got := (ServiceIdentityConfig{Issuer: " https://issuer.example.com "}).issuer(); got != "https://issuer.example.com" {
		t.Errorf("service issuer = %q", got)
	}
}

func TestLocalTenantRPCWithoutServiceIdentity(t *testing.T) {
	f := newTenantReviewFixture(t)
	logs := zlogtest.Capture(t)
	user := f.user(t, "tenant_a", authx.RealmMember)

	for _, env := range []string{"dev", "uat", "prod", "LOCAL", " local"} {
		t.Setenv("APP_ENV", env)
		if _, err := f.rt.tenantCheck(); err == nil {
			t.Errorf("APP_ENV=%q started without service identity", env)
		}
	}

	t.Setenv("APP_ENV", "local")
	f.rt.Config.ServiceIdentity.Mode = "invalid"
	if _, err := f.rt.tenantCheck(); err == nil {
		t.Error("local server accepted an invalid service identity mode")
	}
	f.rt.Config.ServiceIdentity.Mode = ""

	mw, err := f.rt.tenantCheck()
	if err != nil {
		t.Fatal(err)
	}
	if !logs.Has("WARN", "tenant.dynamic: local RPC server started without service_identity; user tokens are still verified and calls from unverified callers without a user token are refused") {
		t.Error("no warning for local start without service identity")
	}
	bad := WithToken(user, "invalid-token")
	other := tenantx.With(user, "tenant_b")
	for _, tc := range []struct {
		name string
		ctx  context.Context
		ok   bool
	}{
		{"valid user", user, true},
		{"invalid token", bad, false},
		{"other tenant", other, false},
		{"anonymous tenant", tenantx.With(callerCtx("gateway", "Get"), "tenant_a"), false},
		{"anonymous without tenant", callerCtx("gateway", "Get"), false},
	} {
		called := false
		_ = mw(func(context.Context, any, any) error { called = true; return nil })(tc.ctx, nil, nil)
		if called != tc.ok {
			t.Errorf("%s: called=%v, want %v", tc.name, called, tc.ok)
		}
	}
}

// Takeover is read once per process, so this runs in a child process.
func TestTakeoverTenantRPCKeepsTakeoverWarning(t *testing.T) {
	if os.Getenv("DEVKIT_TEST_TAKEOVER_CHILD") == "1" {
		f := newTenantReviewFixture(t)
		if takeover() == nil {
			t.Fatal("child is not in takeover mode")
		}
		logs := zlogtest.Capture(t)
		mw, err := f.rt.tenantCheck()
		if err != nil {
			t.Fatal(err)
		}
		if !logs.Has("WARN", "tenant.dynamic: takeover instance cannot verify calling services; anonymous calls with a tenant are refused") {
			t.Error("takeover did not keep its existing warning")
		}
		called := false
		_ = mw(func(context.Context, any, any) error { called = true; return nil })(
			tenantx.With(callerCtx("gateway", "Get"), "tenant_a"), nil, nil)
		if called {
			t.Error("takeover accepted an unverified anonymous call")
		}
		return
	}

	dir := filepath.Join(t.TempDir(), "order")
	conf := filepath.Join(dir, "conf")
	if err := os.MkdirAll(conf, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, ".devkit"), 0o755); err != nil {
		t.Fatal(err)
	}
	marker, _ := json.Marshal(config.TakeoverMarker{Version: config.TakeoverVersion, Service: "order", Env: "dev", Heartbeat: time.Now()})
	if err := os.WriteFile(filepath.Join(dir, config.TakeoverFile), marker, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestTakeoverTenantRPCKeepsTakeoverWarning$", "-test.v")
	cmd.Env = append(os.Environ(), "DEVKIT_TEST_TAKEOVER_CHILD=1", "APP_ENV=local", "CONF_DIR="+conf)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
}

func TestAdminTenantContextAudit(t *testing.T) {
	f := newTenantReviewFixture(t)
	admin := f.user(t, "tenant_a", authx.RealmAdmin)

	if _, err := AdminTenantContext(admin, "tenant_a", []string{"tenant_b"}); err == nil {
		t.Fatal("administrator's own tenant was allowed without being listed")
	}
	same, err := AdminTenantContext(admin, "tenant_a", []string{"tenant_a"})
	if err != nil {
		t.Fatal(err)
	}
	if Token(same) != Token(admin) {
		t.Error("same tenant lost the administrator token")
	}

	switched, err := AdminTenantContext(admin, "tenant_b", []string{"tenant_b"})
	if err != nil {
		t.Fatal(err)
	}
	audit, ok := AdminAuditFromContext(switched)
	want := AdminTenantAudit{UID: 7, OriginalTenant: "tenant_a", TargetTenant: "tenant_b"}
	if !ok || audit != want {
		t.Fatalf("audit = %+v, %v; want %+v", audit, ok, want)
	}
	if _, ok := AdminAuditFromContext(admin); ok {
		t.Error("original context changed")
	}
	if Token(switched) != "" || TenantID(switched) != "tenant_b" {
		t.Errorf("switched context: tenant=%q token present=%v", TenantID(switched), Token(switched) != "")
	}
	if _, ok := UID(switched); ok {
		t.Error("switched context kept the user id")
	}
	for k, v := range metainfo.GetAllPersistentValues(switched) {
		if v == Token(admin) || k == UIDKey || k == TokenKey || k == SIDKey || k == RealmKey {
			t.Errorf("forwarded metadata %s", k)
		}
	}
	for k := range metainfo.GetAllValues(switched) {
		t.Errorf("unexpected transient metadata %s", k)
	}
	if _, ok := AdminAuditFromContext(HTTPTenantContext(switched, "tenant_a")); ok {
		t.Error("a new HTTP tenant context kept the previous audit identity")
	}
}

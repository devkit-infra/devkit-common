package kitexx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type tenantNacos struct {
	config_client.IConfigClient
	mu       sync.Mutex
	content  string
	err      error
	listener func(string, string, string, string)
}

func (f *tenantNacos) GetConfig(p vo.ConfigParam) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return "", f.err
	}
	return f.content, nil
}

func (f *tenantNacos) ListenConfig(p vo.ConfigParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listener = p.OnChange
	return nil
}

func (f *tenantNacos) PublishConfig(p vo.ConfigParam) (bool, error) {
	f.set(p.Content, nil, true)
	return true, nil
}

func (f *tenantNacos) CloseClient() {}

func (f *tenantNacos) set(content string, err error, push bool) {
	f.mu.Lock()
	f.content, f.err = content, err
	l := f.listener
	f.mu.Unlock()
	if push && l != nil {
		l("", "", TenantDomainsDataID, content)
	}
}

const tenantLocal = "service:\n  name: gateway\ntenant:\n  dynamic: true\n  domains:\n    A.Example.com: tenant_a\n    b.example.com: tenant_b\n"

func localTenantRuntime(t *testing.T, content string) (*Runtime, string, error) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "local.yaml")
	if content != "<missing>" {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("APP_ENV", "local")
	t.Setenv("CONF_DIR", dir)
	var cfg Config
	cfg.Service.Name = "gateway"
	cfg.Service.Addr = "127.0.0.1:0"
	cfg.RegistryDisabled = true
	cfg.Log.Output = io.Discard
	cfg.Tenant.Dynamic = true
	rt, err := NewRuntime(cfg)
	zlogtest.Discard(t)
	t.Cleanup(RunShutdownHooks)
	return rt, path, err
}

func TestDynamicTenantLocalStartupAndReload(t *testing.T) {
	for name, content := range map[string]string{
		"missing file":    "<missing>",
		"missing section": "service:\n  name: gateway\n",
		"empty":           "tenant:\n  dynamic: true\n  domains: {}\n",
		"malformed":       "tenant: [\n",
		"duplicate":       "tenant:\n  domains:\n    A.example.com: a\n    a.example.com: b\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := localTenantRuntime(t, content); err == nil {
				t.Fatal("started without a valid domain mapping")
			}
			if DynamicTenants() {
				t.Fatal("failed start left dynamic mode on")
			}
		})
	}

	t.Setenv(TenantEnv, "static_tenant")
	rt, path, err := localTenantRuntime(t, tenantLocal)
	if err != nil {
		t.Fatal(err)
	}
	for host, want := range map[string]string{
		"a.example.com":      "tenant_a",
		"A.EXAMPLE.COM:8443": "tenant_a",
		"a.example.com.":     "tenant_a",
		"b.example.com":      "tenant_b",
	} {
		if id, status := rt.ResolveTenant(host); id != want || status != 0 {
			t.Errorf("%s: %q %d, want %q", host, id, status, want)
		}
	}
	for _, host := range []string{"", "unknown.example.com", "a.example.com/x", "a.example.com:bad", "user@a.example.com"} {
		if _, status := rt.ResolveTenant(host); status != 403 {
			t.Errorf("%q: status %d, want 403", host, status)
		}
	}
	rt.Health().MarkReady()
	if p := rt.Health().Check(context.Background()); p.Code != 200 {
		t.Fatalf("ready: %d %s", p.Code, p.Body)
	}

	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
		rt.tenants.poll()
	}
	write("tenant: [\n")
	if id, _ := rt.ResolveTenant("a.example.com"); id != "tenant_a" {
		t.Fatal("malformed update replaced the valid mapping")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	rt.tenants.poll()
	if _, status := rt.ResolveTenant("a.example.com"); status != 503 {
		t.Fatalf("deleted file: %d", status)
	}
	if p := rt.Health().Check(context.Background()); p.Code != 503 {
		t.Fatalf("ready after deletion: %d", p.Code)
	}
	if p := rt.Health().Live(); p.Code != 200 {
		t.Fatalf("liveness: %d", p.Code)
	}
	write(tenantLocal)
	if id, _ := rt.ResolveTenant("a.example.com"); id != "tenant_a" {
		t.Fatal("did not recover")
	}
	if err := rt.SyncTenantDomains(context.Background(), map[string]string{"c.example.com": "tenant_c"}); err != nil {
		t.Fatal(err)
	}
	rt.tenants.poll()
	if id, _ := rt.ResolveTenant("c.example.com"); id != "tenant_c" {
		t.Fatal("local sync was not applied")
	}
	if TenantID(context.Background()) != "" {
		t.Fatal("dynamic mode fell back to TENANT_CODE")
	}
}

func TestStaticTenantModeUnchanged(t *testing.T) {
	t.Setenv("APP_ENV", "local")
	t.Setenv(TenantEnv, "tenant_static")
	t.Setenv("CONF_DIR", t.TempDir())
	var cfg Config
	cfg.Service.Name = "order"
	cfg.RegistryDisabled = true
	cfg.Log.Output = io.Discard
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(RunShutdownHooks)
	if DynamicTenants() || rt.tenants != nil {
		t.Fatal("dynamic mode is on by default")
	}
	if got := TenantID(context.Background()); got != "tenant_static" {
		t.Fatalf("TenantID = %q", got)
	}
	if err := rt.SyncTenantDomains(context.Background(), map[string]string{"a.example.com": "a"}); err == nil {
		t.Fatal("static mode published domains")
	}
}

func TestDynamicTenantDeployedNeedsNacos(t *testing.T) {
	t.Setenv("APP_ENV", "prod")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "local.yaml"), []byte(tenantLocal), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)
	for _, disabled := range []bool{false, true} {
		var cfg Config
		cfg.Service.Name = "gateway"
		cfg.RegistryDisabled = disabled
		cfg.Nacos.Addrs = []string{"127.0.0.1:1"}
		cfg.Log.Output = io.Discard
		cfg.Tenant.Dynamic = true
		if _, err := NewRuntime(cfg); err == nil {
			RunShutdownHooks()
			t.Fatalf("deployed service started without Nacos (registry_disabled=%v)", disabled)
		}
	}
}

func TestDynamicTenantNacosUpdates(t *testing.T) {
	for _, content := range []string{"", "domains: {}", "domains: [", "other: 1", "domains:\n  a.example.com: [x]\n"} {
		f := &tenantNacos{content: content}
		nc := nacosx.NewFrom(nacosx.Config{}, nil, f)
		tr := &tenantRuntime{Manager: tenantx.NewManager(nil), nacos: nc, stop: make(chan struct{}), done: make(chan struct{})}
		if err := tr.watchNacos(); err == nil {
			t.Errorf("initial content %q accepted", content)
		}
		_ = nc.Close()
	}
	{
		f := &tenantNacos{err: errors.New("down")}
		nc := nacosx.NewFrom(nacosx.Config{}, nil, f)
		tr := &tenantRuntime{Manager: tenantx.NewManager(nil), nacos: nc}
		if err := tr.watchNacos(); err == nil {
			t.Error("unavailable Nacos accepted at start")
		}
		_ = nc.Close()
	}

	logs := zlogtest.Capture(t)
	f := &tenantNacos{content: "domains:\n  a.example.com: tenant_a\n"}
	nc := nacosx.NewFrom(nacosx.Config{}, nil, f)
	defer nc.Close()
	tr := &tenantRuntime{Manager: tenantx.NewManager(nil), nacos: nc, stop: make(chan struct{}), done: make(chan struct{})}
	if err := tr.watchNacos(); err != nil {
		t.Fatal(err)
	}
	defer tr.sub.Close()
	rt := &Runtime{tenants: tr}
	rt.Config.Tenant.Dynamic = true
	rt.health = newHealth(rt)
	rt.health.MarkReady()

	check := func(step, want string, status int) {
		t.Helper()
		id, got := rt.ResolveTenant("a.example.com")
		if id != want || got != status {
			t.Fatalf("%s: %q %d, want %q %d", step, id, got, want, status)
		}
	}
	check("initial", "tenant_a", 0)

	f.set("domains:\n  a.example.com: tenant_b\n", nil, true)
	check("updated", "tenant_b", 0)

	f.set("domains: [broken", nil, true)
	check("malformed", "tenant_b", 0)
	if !logs.Has("WARN", "tenant domains update rejected; keeping the previous mapping") {
		t.Error("no warning for malformed update")
	}

	f.set("", errors.New("connection lost"), true)
	check("disconnect during notification", "tenant_b", 0)
	tr.poll()
	check("disconnect during poll", "tenant_b", 0)
	if !logs.Has("WARN", "cannot read tenant domains; keeping the last valid mapping") {
		t.Error("no warning for disconnect")
	}
	if p := rt.Health().Check(context.Background()); p.Code != 200 {
		t.Fatalf("disconnect made service unready: %d", p.Code)
	}

	f.set("", nil, true)
	check("deleted", "", 503)
	if p := rt.Health().Check(context.Background()); p.Code != 503 {
		t.Fatalf("deleted mapping: readiness %d", p.Code)
	}

	// Recovery without a notification is found by the periodic read.
	f.set("domains:\n  a.example.com: tenant_a\n", nil, false)
	tr.poll()
	check("recovered", "tenant_a", 0)
	f.set("domains: {}\n", nil, true)
	check("emptied", "", 503)
	if err := nc.Publish(TenantDomainsDataID, "domains:\n  a.example.com: tenant_c\n"); err != nil {
		t.Fatal(err)
	}
	check("published", "tenant_c", 0)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				rt.ResolveTenant("a.example.com")
			}
		}()
	}
	for j := 0; j < 20; j++ {
		f.set(fmt.Sprintf("domains:\n  a.example.com: t%d\n", j), nil, true)
	}
	wg.Wait()
}

func TestDynamicTenantRPCAndJobs(t *testing.T) {
	rt, _, err := localTenantRuntime(t, tenantLocal)
	if err != nil {
		t.Fatal(err)
	}
	priv, pub, err := authx.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	issuer, err := authx.NewIssuer(authx.Config{Enabled: true, Issuer: "shop", PrivateKey: priv}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	a := HTTPTenantContext(context.Background(), "tenant_a")
	b := HTTPTenantContext(context.Background(), "tenant_b")
	tokens, err := issuer.LoginTenant(a, "tenant_a", authx.RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	ver, err := authx.NewVerifier(authx.Config{Enabled: true, Issuer: "shop", PublicKeys: []string{pub}, Realm: authx.RealmMember}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	id, err := ver.Verify(a, tokens.AccessToken)
	if err != nil {
		t.Fatal(err)
	}

	rt.Config.Identity = IdentityConfig{Mode: IdentityLog, PublicKeys: []string{pub}, Issuer: "shop"}
	t.Setenv("APP_ENV", "prod")
	if _, err := rt.tenantCheck(); err == nil {
		t.Fatal("deployed dynamic RPC server started without service identity")
	}
	t.Setenv("APP_ENV", "local")
	cluster := newFakeCluster(t)
	rt.Config.ServiceIdentity = cluster.cfg
	rt.Config.ServiceIdentity.Mode = IdentityLog
	tenantMW, err := rt.tenantCheck()
	if err != nil {
		t.Fatal(err)
	}
	svcMW, err := ServiceIdentityCheck(rt.Config.ServiceIdentity)
	if err != nil {
		t.Fatal(err)
	}
	svcToken := cluster.token(t, cluster.key, "system:serviceaccount:sportsbook-dev:gateway", "sportsbook-rpc", time.Now().Add(time.Hour))

	base := func(tenant string, service bool) context.Context {
		ctx := callerCtx("gateway", "Get")
		if tenant != "" {
			ctx = metainfo.WithPersistentValue(ctx, TenantKey, tenant)
		}
		if service {
			ctx = metainfo.WithValue(ctx, SvcTokenKey, svcToken)
		}
		return ctx
	}
	user := func(ctx context.Context) context.Context { return WithToken(WithIdentity(ctx, id), tokens.AccessToken) }

	cases := []struct {
		name string
		ctx  context.Context
		ok   bool
	}{
		{"matching token", user(base("tenant_a", false)), true},
		{"other tenant", user(base("tenant_b", true)), false},
		{"token without tenant", user(base("", true)), false},
		{"claimed user without token", WithIdentity(base("tenant_a", true), id), false},
		{"token without claimed user", WithToken(base("tenant_a", true), tokens.AccessToken), false},
		{"anonymous verified service", base("tenant_a", true), true},
		{"anonymous unverified service", base("tenant_a", false), false},
		{"anonymous unknown tenant", base("tenant_x", true), false},
		{"no tenant unverified", base("", false), false},
		{"system call of verified service", base("", true), true},
	}
	for _, tc := range cases {
		called := false
		err := svcMW(tenantMW(func(ctx context.Context, _, _ any) error {
			called = true
			return nil
		}))(tc.ctx, nil, nil)
		if called != tc.ok {
			t.Errorf("%s: called=%v err=%v code=%d", tc.name, called, err, busyCode(tc.ctx))
		}
	}

	if _, err := WithJobTenant(a, "tenant_b"); err == nil {
		t.Error("a request switched tenant as a background job")
	}
	job := tenantx.JobContext(user(a))
	var seen []string
	if err := ForEachTenant(job, func(ctx context.Context) error {
		if _, ok := UID(ctx); ok || Token(ctx) != "" {
			t.Error("background job kept the user identity")
		}
		seen = append(seen, TenantID(ctx))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(seen) != "[tenant_a tenant_b]" {
		t.Errorf("job tenants: %v", seen)
	}
	if _, err := WithJobTenant(job, "tenant_x"); err == nil {
		t.Error("job accepted an unknown tenant")
	}

	admin := WithIdentity(a, authx.Identity{Realm: authx.RealmAdmin, UID: 1, SID: "s"})
	admin = WithToken(admin, "admin-token")
	if _, err := AdminTenantContext(admin, "tenant_b", []string{"tenant_a"}); err == nil {
		t.Error("admin acted on a tenant not allowed")
	}
	switched, err := AdminTenantContext(admin, "tenant_b", []string{"tenant_a", "tenant_b"})
	if err != nil {
		t.Fatal(err)
	}
	if TenantID(switched) != "tenant_b" || Token(switched) != "" {
		t.Errorf("switched admin context: tenant %q token %q", TenantID(switched), Token(switched))
	}
	if _, err := AdminTenantContext(user(b), "tenant_b", []string{"tenant_b"}); err == nil {
		t.Error("member used the admin helper")
	}
	if got := AdminTenants(admin, []string{"tenant_b", "unknown", "tenant_b"}); fmt.Sprint(got) != "[tenant_b]" {
		t.Errorf("AdminTenants = %v", got)
	}

	_ = rt.tenants.Apply(nil, tenantx.ErrEmpty)
	ctx := base("tenant_a", true)
	called := false
	_ = svcMW(tenantMW(func(context.Context, any, any) error { called = true; return nil }))(ctx, nil, nil)
	if called || busyCode(ctx) != CodeTenantUnavailable {
		t.Errorf("empty mapping: called=%v code=%d", called, busyCode(ctx))
	}
}

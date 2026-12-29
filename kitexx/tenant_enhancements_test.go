package kitexx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
)

func TestWithServiceTenant(t *testing.T) {
	snap, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n  b.example.com: tenant_b\n")
	if err != nil {
		t.Fatal(err)
	}
	m := tenantx.NewManager(snap)
	tenantx.Install(m)
	defer tenantx.Uninstall(m)

	dirty := context.Background()
	dirty = metainfo.WithPersistentValue(dirty, UIDKey, "99")
	dirty = metainfo.WithPersistentValue(dirty, RealmKey, string(authx.RealmMember))
	dirty = metainfo.WithPersistentValue(dirty, SIDKey, "sid-1")
	dirty = metainfo.WithPersistentValue(dirty, "UTOKEN", "tok-1")
	dirty = context.WithValue(dirty, adminTenantAuditKey{}, AdminTenantAudit{UID: 1, OriginalTenant: "platform", TargetTenant: "tenant_a"})

	ctx, err := WithServiceTenant(dirty, "tenant_a")
	if err != nil {
		t.Fatalf("WithServiceTenant valid: %v", err)
	}
	if TenantID(ctx) != "tenant_a" {
		t.Fatalf("TenantID = %q, want tenant_a", TenantID(ctx))
	}
	if _, ok := UID(ctx); ok || Realm(ctx) != "" || Token(ctx) != "" {
		t.Fatalf("user identity leaked: realm=%q token=%q", Realm(ctx), Token(ctx))
	}
	if _, ok := AdminAuditFromContext(ctx); ok {
		t.Fatal("AdminTenantAudit leaked")
	}

	if _, err := WithServiceTenant(context.Background(), "unknown"); err == nil {
		t.Fatal("expected error for unknown tenant")
	}
	if _, err := WithServiceTenant(context.Background(), DefaultAdminTenant); err == nil {
		t.Fatal("platform admin tenant must not be usable as a business service tenant")
	}
}

func TestWithServiceTenantStaticMode(t *testing.T) {
	t.Setenv(TenantEnv, "static_tenant")
	dirty := metainfo.WithPersistentValue(context.Background(), UIDKey, "99")
	ctx, err := WithServiceTenant(dirty, "static_tenant")
	if err != nil {
		t.Fatalf("static WithServiceTenant valid: %v", err)
	}
	if _, ok := UID(ctx); ok {
		t.Fatal("static WithServiceTenant leaked UID")
	}
	if _, err := WithServiceTenant(context.Background(), "other"); err == nil {
		t.Fatal("static WithServiceTenant allowed mismatched tenant")
	}
}

func TestAdminPlatformTenantContextAndRPC(t *testing.T) {
	snap, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n  b.example.com: tenant_b\n")
	if err != nil {
		t.Fatal(err)
	}
	m := tenantx.NewManager(snap)
	tenantx.Install(m)
	defer tenantx.Uninstall(m)

	// Platform tenant is never listed in JobTenants.
	ids, err := JobTenants(tenantx.JobContext(context.Background()))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if id == DefaultAdminTenant {
			t.Fatalf("JobTenants must not contain admin tenant %q: %v", DefaultAdminTenant, ids)
		}
	}

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	priv, pub, err := authx.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := authx.NewIssuer(authx.Config{Enabled: true, Issuer: "gav", PrivateKey: priv}, rdb)
	if err != nil {
		t.Fatal(err)
	}

	platformCtx := HTTPTenantContext(context.Background(), DefaultAdminTenant)
	adminTok, err := issuer.LoginTenant(platformCtx, DefaultAdminTenant, authx.RealmAdmin, 7)
	if err != nil {
		t.Fatal(err)
	}
	// RealmMember must never be issued a token under the platform admin tenant.
	if _, err := issuer.LoginTenant(platformCtx, DefaultAdminTenant, authx.RealmMember, 88); err == nil {
		t.Fatal("LoginTenant allowed RealmMember on platform admin tenant")
	}
	checker, err := authx.NewTenantTokenChecker([]string{pub}, "gav", authx.Config{})
	if err != nil {
		t.Fatal(err)
	}
	adminID, err := checker.Check(adminTok.AccessToken)
	if err != nil {
		t.Fatal(err)
	}

	adminCtx := HTTPTenantContext(context.Background(), DefaultAdminTenant)
	adminCtx = metainfo.WithPersistentValue(adminCtx, UIDKey, "7")
	adminCtx = metainfo.WithPersistentValue(adminCtx, RealmKey, string(authx.RealmAdmin))
	adminCtx = metainfo.WithPersistentValue(adminCtx, SIDKey, adminID.SID)
	adminCtx = metainfo.WithPersistentValue(adminCtx, "UTOKEN", adminTok.AccessToken)

	// Staying on platform tenant keeps admin identity without needing platform in allowedTenantIDs.
	sameCtx, err := AdminTenantContext(adminCtx, DefaultAdminTenant, []string{"tenant_a"})
	if err != nil {
		t.Fatalf("stay on platform tenant: %v", err)
	}
	if uid, ok := UID(sameCtx); !ok || uid != 7 || Token(sameCtx) == "" {
		t.Fatalf("platform stay lost admin identity: uid=%d ok=%v", uid, ok)
	}

	// Switching from platform tenant to an allowed business tenant strips admin token and records audit.
	bizCtx, err := AdminTenantContext(adminCtx, "tenant_a", []string{"tenant_a"})
	if err != nil {
		t.Fatalf("switch to tenant_a: %v", err)
	}
	if TenantID(bizCtx) != "tenant_a" || Token(bizCtx) != "" {
		t.Fatalf("switched ctx: tenant=%q token=%q", TenantID(bizCtx), Token(bizCtx))
	}
	audit, ok := AdminAuditFromContext(bizCtx)
	if !ok || audit.UID != 7 || audit.OriginalTenant != DefaultAdminTenant || audit.TargetTenant != "tenant_a" {
		t.Fatalf("unexpected audit: %+v ok=%v", audit, ok)
	}
	// Switching back to platform from an already switched business context must be refused.
	if _, err := AdminTenantContext(bizCtx, DefaultAdminTenant, []string{DefaultAdminTenant, "tenant_a"}); err == nil {
		t.Fatal("AdminTenantContext allowed switching back to platform from switched business context")
	}

	// RPC tenantCheck allows RealmAdmin with platform tenant, refuses RealmMember and service-identity with platform tenant.
	rt := &Runtime{
		Config: Config{
			Tenant:   TenantConfig{Dynamic: true},
			Identity: IdentityConfig{Issuer: "gav", PublicKeys: []string{pub}},
		},
		tenants: &tenantRuntime{Manager: m},
	}
	mw, err := rt.tenantCheck()
	if err != nil {
		t.Fatal(err)
	}
	ep := mw(func(ctx context.Context, req, resp any) error { return nil })

	if err := ep(adminCtx, nil, nil); err != nil {
		t.Fatalf("RPC tenantCheck refused RealmAdmin on platform tenant: %v", err)
	}
	// Service identity carrying platform tenant must be refused.
	svcPlatformCtx := context.WithValue(HTTPTenantContext(context.Background(), DefaultAdminTenant), verifiedCallerKey{}, "ser-admin-api")
	if err := ep(svcPlatformCtx, nil, nil); err == nil {
		t.Fatal("RPC tenantCheck allowed service identity on platform tenant")
	}

	// Emptying consumer brand domains must STILL allow authenticated RealmAdmin platform RPC,
	// while refusing consumer tenant RPC (5001) and service-identity platform RPC.
	_ = m.Apply(nil, tenantx.ErrEmpty)
	if err := ep(adminCtx, nil, nil); err != nil {
		t.Fatalf("RPC tenantCheck refused RealmAdmin on platform tenant when domains empty: %v", err)
	}
	if err := ep(svcPlatformCtx, nil, nil); err == nil {
		t.Fatal("RPC tenantCheck allowed service identity on platform tenant when domains empty")
	}
	svcBizCtx := context.WithValue(HTTPTenantContext(context.Background(), "tenant_a"), verifiedCallerKey{}, "ser-api")
	if err := ep(svcBizCtx, nil, nil); err == nil {
		t.Fatal("RPC tenantCheck allowed business tenant when domains empty")
	}
	_ = m.Apply(snap, nil)

	// Admin tenant collision with business tenant is refused on runtime Apply and startup.
	colliding, err := tenantx.Parse("domains:\n  p.example.com: platform\n")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(colliding, nil); err == nil {
		t.Fatal("Manager.Apply accepted business tenant colliding with admin_tenant")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "local.yaml"), []byte("tenant:\n  dynamic: true\n  domains:\n    p.example.com: platform\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)
	var collideCfg Config
	collideCfg.Service.Name = "ser-collide"
	collideCfg.Service.Addr = ":0"
	collideCfg.RegistryDisabled = true
	collideCfg.Tenant.Dynamic = true
	if _, err := NewRuntime(collideCfg); err == nil {
		t.Fatal("NewRuntime succeeded despite admin_tenant collision in local.yaml")
	}

	// Admin gateway /readyz stays 200 (degraded) when consumer domains are empty; consumer gateway returns 503.
	adminRT := &Runtime{
		Config:  Config{Tenant: TenantConfig{Dynamic: true, AdminHosts: []string{"admin.example.com"}}},
		tenants: &tenantRuntime{Manager: m, adminHosts: map[string]bool{"admin.example.com": true}},
	}
	adminRT.Health().MarkReady()
	consumerRT := &Runtime{
		Config:  Config{Tenant: TenantConfig{Dynamic: true}},
		tenants: &tenantRuntime{Manager: m},
	}
	consumerRT.Health().MarkReady()
	_ = m.Apply(nil, tenantx.ErrEmpty)

	recAdmin := httptest.NewRecorder()
	adminRT.Health().ReadyHandler().ServeHTTP(recAdmin, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recAdmin.Code != http.StatusOK || !strings.Contains(recAdmin.Body.String(), "degraded") {
		t.Fatalf("admin gateway /readyz with empty domains: code=%d body=%q", recAdmin.Code, recAdmin.Body.String())
	}
	recConsumer := httptest.NewRecorder()
	consumerRT.Health().ReadyHandler().ServeHTTP(recConsumer, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recConsumer.Code != http.StatusServiceUnavailable {
		t.Fatalf("consumer gateway /readyz with empty domains: code=%d body=%q", recConsumer.Code, recConsumer.Body.String())
	}
	_ = m.Apply(snap, nil)

	// Fabricate a member token with tenant_a and attempt to present it under platform tenant.
	tenantACtx := HTTPTenantContext(context.Background(), "tenant_a")
	memberTok, err := issuer.LoginTenant(tenantACtx, "tenant_a", authx.RealmMember, 88)
	if err != nil {
		t.Fatal(err)
	}
	memberID, err := checker.Check(memberTok.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	memberCtx := HTTPTenantContext(context.Background(), DefaultAdminTenant)
	memberCtx = metainfo.WithPersistentValue(memberCtx, UIDKey, "88")
	memberCtx = metainfo.WithPersistentValue(memberCtx, RealmKey, string(authx.RealmMember))
	memberCtx = metainfo.WithPersistentValue(memberCtx, SIDKey, memberID.SID)
	memberCtx = metainfo.WithPersistentValue(memberCtx, "UTOKEN", memberTok.AccessToken)
	if err := ep(memberCtx, nil, nil); err == nil {
		t.Fatal("RPC tenantCheck allowed RealmMember on platform tenant")
	}
}

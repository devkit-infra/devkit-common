package kitexx

import (
	"context"
	"testing"

	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/devkit-infra/devkit-common/tenantx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestTenantCheckPerRequest(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(TenantEnv, "tenant_a") // the deployment's own name plays no part in this mode
	mw, err := TenantCheck(TenantConfig{Mode: TenantPerRequest})
	if err != nil {
		t.Fatal(err)
	}
	var seen string
	called := 0
	ep := mw(func(ctx context.Context, req, resp any) error { called++; seen = tenantx.ID(ctx); return nil })

	// No tenant, an empty one, one that is not a tenant id: refused with 1001, the handler does not run.
	for _, bad := range []string{"", "Tenant A", "a:b"} {
		ctx := callerCtx("ser-api", "Get")
		if bad != "" {
			ctx = metainfo.WithPersistentValue(ctx, tenantx.Key, bad)
		}
		if err := ep(ctx, nil, nil); err != nil {
			t.Fatalf("%q: %v", bad, err)
		}
		if code, ok := bizCode(ctx, nil); !ok || code != CodeBadParam {
			t.Errorf("%q: code %d %v, want %d", bad, code, ok, CodeBadParam)
		}
	}
	if called != 0 {
		t.Fatalf("the handler ran %d times for calls without a tenant", called)
	}

	ctx, _ := tenantx.With(callerCtx("ser-api", "Get"), "tenant_b")
	if err := ep(ctx, nil, nil); err != nil || called != 1 || seen != "tenant_b" {
		t.Fatalf("a call of tenant_b: err %v, called %d, handler saw %q", err, called, seen)
	}
	if _, ok := bizCode(ctx, nil); ok {
		t.Error("a call with a tenant was answered with a business error")
	}
	if got := TenantID(ctx); got != "tenant_b" {
		t.Errorf("TenantID = %q", got)
	}
}

// One tenant, one deployment: nothing names a tenant and nothing changes. A
// call that does name one (a shared gateway in front of a tenant that has a
// deployment of its own) is served when it is this deployment's and refused
// when it is another's, and the handler never sees a tenant in the context:
// the keys of this deployment are not keyed by tenant for some requests only.
func TestTenantCheckPerDeployment(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(TenantEnv, "tenant_a")
	for _, cfg := range []TenantConfig{{}, {Mode: TenantPerDeployment}} {
		mw, err := TenantCheck(cfg)
		if err != nil {
			t.Fatal(err)
		}
		seen, called := "unset", 0
		ep := mw(func(ctx context.Context, req, resp any) error { called++; seen = tenantx.ID(ctx); return nil })

		ctx := callerCtx("ser-api", "Get")
		if err := ep(ctx, nil, nil); err != nil || called != 1 || seen != "" {
			t.Fatalf("a call without a tenant: err %v, called %d, saw %q", err, called, seen)
		}
		if got := TenantID(ctx); got != "tenant_a" {
			t.Errorf("TenantID without a request tenant = %q, want the deployment's", got)
		}

		ctx, _ = tenantx.With(callerCtx("ser-api", "Get"), "tenant_a")
		if err := ep(ctx, nil, nil); err != nil || called != 2 || seen != "" {
			t.Fatalf("a call that names this deployment's tenant: err %v, called %d, saw %q", err, called, seen)
		}

		ctx, _ = tenantx.With(callerCtx("ser-api", "Get"), "tenant_b")
		if err := ep(ctx, nil, nil); err != nil {
			t.Fatal(err)
		}
		if code, ok := bizCode(ctx, nil); !ok || code != CodeForbidden || called != 2 {
			t.Fatalf("a call for another tenant: code %d %v, handler calls %d", code, ok, called)
		}
	}
}

func TestTenantMode(t *testing.T) {
	if _, err := TenantCheck(TenantConfig{Mode: "shared"}); err == nil {
		t.Error("an unknown mode was accepted")
	}
	if (TenantConfig{}).PerRequest() || (TenantConfig{Mode: "shared"}).PerRequest() {
		t.Error("PerRequest without mode request")
	}
	t.Setenv(tenantModeEnv, TenantPerRequest)
	if !(TenantConfig{}).PerRequest() {
		t.Error("TENANT_MODE=request not taken for an empty section")
	}
	if (TenantConfig{Mode: TenantPerDeployment}).PerRequest() {
		t.Error("the environment won over the section")
	}
}

package kitexx

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/cloudwego/kitex/pkg/endpoint"
	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/server"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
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

// Two tenants number their users independently: the same request_id from uid
// 7 of two tenants must not answer the second with the first one's result.
// Without a tenant the key is what it always was.
func TestIdempotencyKeyIsPerTenant(t *testing.T) {
	ctx := rpcinfo.NewCtxWithRPCInfo(context.Background(), rpcinfo.NewRPCInfo(rpcinfo.NewEndpointInfo("ser-api", "", nil, nil), rpcinfo.NewEndpointInfo("svc", "", nil, nil), rpcinfo.NewInvocation("svc", "DoIt"), nil, nil))
	login := WithIdentity(ctx, authx.Identity{UID: 7, Realm: authx.RealmMember})
	a, _ := tenantx.With(login, "tenant_a")
	b, _ := tenantx.With(login, "tenant_b")

	plain := idempotencyKey(login, "svc", "r1")
	if !strings.HasPrefix(plain, "idem:svc:DoIt:u:member:7:") {
		t.Fatalf("the key without a tenant changed: %s", plain)
	}
	ka, kb := idempotencyKey(a, "svc", "r1"), idempotencyKey(b, "svc", "r1")
	if ka == kb || ka == plain || !strings.HasPrefix(ka, "idem:svc:DoIt:t:tenant_a:u:member:7:") {
		t.Fatalf("keys: %s / %s / %s", ka, kb, plain)
	}
	// A call without a login (a service acting for a tenant) is scoped by tenant as well.
	sa, _ := tenantx.With(ctx, "tenant_a")
	sb, _ := tenantx.With(ctx, "tenant_b")
	if x, y := idempotencyKey(sa, "svc", "r1"), idempotencyKey(sb, "svc", "r1"); x == y || !strings.HasPrefix(x, "idem:svc:DoIt:t:tenant_a:s:ser-api:") {
		t.Fatalf("service keys: %s / %s", x, y)
	}
	if got := idempotencyKey(ctx, "svc", "r1"); !strings.HasPrefix(got, "idem:svc:DoIt:s:ser-api:") {
		t.Fatalf("the service key without a tenant changed: %s", got)
	}
}

// The login a call claims must be of the tenant the call names: identity:
// checks the token's tenant, which the caller cannot write.
func TestIdentityCheckComparesTheTenant(t *testing.T) {
	zlogtest.Discard(t)
	priv, pub, err := authx.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { rdb.Close() })
	iss, err := authx.NewIssuer(authx.Config{Enabled: true, Issuer: "shop", PrivateKey: priv}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	mw, err := IdentityCheck(IdentityConfig{Mode: IdentityEnforce, PublicKeys: []string{pub}, Issuer: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	called := 0
	ep := mw(func(ctx context.Context, req, resp any) error { called++; return nil })

	a, _ := tenantx.With(context.Background(), "tenant_a")
	tokA, err := iss.Login(a, authx.RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	tokNone, err := iss.Login(context.Background(), authx.RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	chk, _ := authx.NewTokenChecker([]string{pub}, "shop")
	call := func(tenant, token string) (int32, bool) {
		id, err := chk.Check(token)
		if err != nil {
			t.Fatal(err)
		}
		ctx := callerCtx("ser-api", "Get")
		if tenant != "" {
			ctx, _ = tenantx.With(ctx, tenant)
		}
		ctx = WithToken(WithIdentity(ctx, id), token)
		if err := ep(ctx, nil, nil); err != nil {
			t.Fatal(err)
		}
		return bizCode(ctx, nil)
	}
	if code, refused := call("tenant_a", tokA.AccessToken); refused {
		t.Fatalf("tenant_a's login in a call of tenant_a: code %d", code)
	}
	if code, refused := call("", tokNone.AccessToken); refused {
		t.Fatalf("a login without a tenant in a call that names none: code %d", code)
	}
	if called != 2 {
		t.Fatalf("handler calls: %d", called)
	}
	for name, c := range map[string][2]string{
		"tenant_a's login in a call of tenant_b":          {"tenant_b", tokA.AccessToken},
		"tenant_a's login in a call that names no tenant": {"", tokA.AccessToken},
		"a login without a tenant in a call of tenant_a":  {"tenant_a", tokNone.AccessToken},
	} {
		if code, refused := call(c[0], c[1]); !refused || code != CodeUnauthenticated {
			t.Errorf("%s: code %d refused %v, want %d", name, code, refused, CodeUnauthenticated)
		}
	}
	if called != 2 {
		t.Fatalf("the handler ran for a login of another tenant: %d calls", called)
	}
}

// Through real Kitex, client and server over the TTHeader: the tenant of the
// caller's context arrives as the tenant of the handler's, and a call that
// names none is answered with 1001 without reaching the handler.
func TestTenantThroughRealKitex(t *testing.T) {
	zlogtest.Discard(t)
	check, err := TenantCheck(TenantConfig{Mode: TenantPerRequest})
	if err != nil {
		t.Fatal(err)
	}
	seen := make(chan string, 4)
	const svc = "answer-tenant"
	addr := startAnswer(t, svc,
		server.WithMiddleware(LoggingMiddleware()),
		server.WithMiddleware(check),
		server.WithMiddleware(func(next endpoint.Endpoint) endpoint.Endpoint {
			return func(ctx context.Context, req, resp any) error {
				seen <- tenantx.ID(ctx)
				return next(ctx, req, resp)
			}
		}))
	cli := answerClient(t, addr, svc, "ser-api")
	call := func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := cli.GenericCall(ctx, "Answer", `{"what":"ok"}`)
		return err
	}

	ctx, _ := tenantx.With(context.Background(), "tenant_a")
	if err := call(ctx); err != nil {
		t.Fatalf("a call of tenant_a: %v", err)
	}
	select {
	case got := <-seen:
		if got != "tenant_a" {
			t.Fatalf("the handler's context names %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the call did not reach the handler")
	}

	if b, ok := kerrors.FromBizStatusError(call(context.Background())); !ok || b.BizStatusCode() != CodeBadParam {
		t.Fatalf("a call without a tenant: %v", b)
	}
	select {
	case got := <-seen:
		t.Fatalf("a call without a tenant reached the handler (as %q)", got)
	default:
	}
}

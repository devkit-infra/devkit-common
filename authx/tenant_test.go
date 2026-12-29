package authx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/internal/tenantx"
)

func dynamicAuthTenants(t *testing.T) *tenantx.Manager {
	t.Helper()
	s, err := tenantx.Build(map[string]string{"a.example.com": "tenant_a", "b.example.com": "tenant_b"})
	if err != nil {
		t.Fatal(err)
	}
	m := tenantx.NewManager(s)
	tenantx.Install(m)
	t.Cleanup(func() { tenantx.Uninstall(m) })
	return m
}

func TestDynamicTenantSessions(t *testing.T) {
	for _, single := range []bool{true, false} {
		t.Run(fmt.Sprintf("single=%v", single), func(t *testing.T) {
			mr := miniredis.RunT(t)
			rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			defer rdb.Close()
			testTenantSessions(t, rdb, single)
		})
	}
	if addr := os.Getenv("AUTHX_TEST_REDIS_ADDR"); addr != "" {
		t.Run("real redis", func(t *testing.T) {
			rdb := redis.NewClient(&redis.Options{Addr: addr})
			defer rdb.Close()
			testTenantSessions(t, rdb, true)
		})
	}
}

func testTenantSessions(t *testing.T, rdb *redis.Client, single bool) {
	m := dynamicAuthTenants(t)
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := NewIssuer(Config{Enabled: true, Issuer: "shop", PrivateKey: priv, SingleSession: &single}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	ver, err := NewVerifier(Config{Enabled: true, Issuer: "shop", PublicKeys: []string{pub}, Realm: RealmMember}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	a := tenantx.With(context.Background(), "tenant_a")
	b := tenantx.With(context.Background(), "tenant_b")

	ta, err := issuer.LoginTenant(a, "tenant_a", RealmMember, 42)
	if err != nil {
		t.Fatal(err)
	}
	tb, err := issuer.Login(b, RealmMember, 42)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := issuer.LoginTenant(a, "tenant_b", RealmMember, 42); !errors.Is(err, ErrTenantMismatch) {
		t.Errorf("issued for another tenant: %v", err)
	}
	if _, err := issuer.Login(context.Background(), RealmMember, 42); err == nil {
		t.Error("issued without a tenant")
	}

	ida, err := ver.Verify(a, ta.AccessToken)
	if err != nil {
		t.Fatalf("login in another tenant ended this session: %v", err)
	}
	idb, err := ver.Verify(b, tb.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	if ida.TenantID != "tenant_a" || idb.TenantID != "tenant_b" {
		t.Fatalf("identities: %+v %+v", ida, idb)
	}
	for _, p := range []struct {
		tenant string
		id     Identity
		tok    Tokens
	}{{"tenant_a", ida, ta}, {"tenant_b", idb, tb}} {
		if n, err := rdb.Exists(context.Background(), tenantAlive(p.tenant, p.id.SID)).Result(); err != nil || n != 1 {
			t.Errorf("%s session missing: %d %v", p.tenant, n, err)
		}
		raw, err := rdb.Get(context.Background(), keyRefresh(hashToken(p.tok.RefreshToken))).Result()
		if err != nil {
			t.Fatal(err)
		}
		var rec refreshRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil || rec.TenantID != p.tenant {
			t.Errorf("refresh record %s: %v", raw, err)
		}
	}

	if _, err := ver.Verify(b, ta.AccessToken); !errors.Is(err, ErrTenantMismatch) {
		t.Errorf("cross-tenant access: %v", err)
	}
	if _, err := ver.Verify(context.Background(), ta.AccessToken); err == nil {
		t.Error("verified without a context tenant")
	}
	if _, err := issuer.Refresh(b, ta.RefreshToken); !errors.Is(err, ErrRefreshInvalid) {
		t.Errorf("cross-tenant refresh: %v", err)
	}
	if err := issuer.Logout(b, ta.RefreshToken, ta.AccessToken); !errors.Is(err, ErrTenantMismatch) {
		t.Errorf("cross-tenant logout: %v", err)
	}

	next, err := issuer.Refresh(a, ta.RefreshToken)
	if err != nil {
		t.Fatalf("refresh after refused cross-tenant attempts: %v", err)
	}
	if id, err := ver.Verify(a, next.AccessToken); err != nil || id.TenantID != "tenant_a" {
		t.Fatalf("refreshed identity %+v: %v", id, err)
	}
	if _, err := issuer.Refresh(b, ta.RefreshToken); !errors.Is(err, ErrRefreshInvalid) {
		t.Errorf("cross-tenant replay: %v", err)
	}

	// A refresh record without a tenant is refused in dynamic mode.
	legacy := "legacy-refresh-" + randomID(8)
	raw, _ := json.Marshal(refreshRecord{Realm: RealmMember, UID: 42, SID: ida.SID})
	if err := rdb.Set(context.Background(), keyRefresh(hashToken(legacy)), raw, defaultRefreshTTL).Err(); err != nil {
		t.Fatal(err)
	}
	defer rdb.Del(context.Background(), keyRefresh(hashToken(legacy)))
	if _, err := issuer.Refresh(a, legacy); !errors.Is(err, ErrRefreshInvalid) {
		t.Errorf("refresh without tenant: %v", err)
	}

	if err := issuer.RevokeAll(a, RealmMember, 42, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(a, next.AccessToken); !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("revoked session: %v", err)
	}
	if _, err := ver.Verify(b, tb.AccessToken); err != nil {
		t.Errorf("revoking one tenant ended another: %v", err)
	}
	if err := issuer.Logout(b, tb.RefreshToken, tb.AccessToken); err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(b, tb.AccessToken); err == nil {
		t.Error("logged-out session still valid")
	}

	_ = m.Apply(nil, tenantx.ErrEmpty)
	if _, err := issuer.Login(a, RealmMember, 42); !errors.Is(err, tenantx.ErrUnavailable) {
		t.Errorf("login with empty mapping: %v", err)
	}

	keys, _ := rdb.Keys(context.Background(), "auth:*").Result()
	for _, k := range keys {
		if strings.HasPrefix(k, "auth:sess:") || strings.HasPrefix(k, "auth:sid:") {
			t.Errorf("dynamic mode wrote static session key %s", k)
		}
	}
}

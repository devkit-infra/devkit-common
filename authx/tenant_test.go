package authx

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/tenantx"
)

func tenantCtx(t *testing.T, id string) context.Context {
	t.Helper()
	ctx, err := tenantx.With(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

// Two tenants number their users independently. Where requests name their
// tenant, uid 7 of one and uid 7 of the other are two principals: a login of
// one does not end the other's session, a token of one is no login at the
// other, and neither is a token without a tenant.
func TestSessionsArePerTenant(t *testing.T) {
	iss, ver, srv := setup(t) // single session per principal
	a, b, none := tenantCtx(t, "tenant_a"), tenantCtx(t, "tenant_b"), context.Background()

	ta, err := iss.Login(a, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	tb, err := iss.Login(b, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	tn, err := iss.Login(none, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}

	// Each login stands: none replaced another's.
	ida, err := ver.Verify(a, ta.AccessToken)
	if err != nil || ida.Tenant != "tenant_a" || ida.UID != 7 {
		t.Fatalf("tenant_a's token at tenant_a: %+v %v", ida, err)
	}
	if id, err := ver.Verify(b, tb.AccessToken); err != nil || id.Tenant != "tenant_b" {
		t.Fatalf("tenant_b's token at tenant_b: %+v %v", id, err)
	}
	if id, err := ver.Verify(none, tn.AccessToken); err != nil || id.Tenant != "" {
		t.Fatalf("a token without a tenant where requests name none: %+v %v", id, err)
	}

	// A token is a login under its own tenant only.
	for name, c := range map[string]struct {
		ctx   context.Context
		token string
	}{
		"tenant_a's token at tenant_b":         {b, ta.AccessToken},
		"tenant_a's token without a tenant":    {none, ta.AccessToken},
		"a token without a tenant at tenant_a": {a, tn.AccessToken},
		"tenant_b's token at tenant_a":         {a, tb.AccessToken},
	} {
		if _, err := ver.Verify(c.ctx, c.token); !errors.Is(err, ErrInvalidToken) {
			t.Errorf("%s: %v, want ErrInvalidToken", name, err)
		}
	}

	// The keys named after the principal carry the tenant; without one they are what they were.
	keys := strings.Join(srv.Keys(), "\n")
	for _, want := range []string{"auth:sess:t:tenant_a:member:7", "auth:sess:t:tenant_b:member:7", "auth:sess:member:7", "auth:sessions:t:tenant_a:member:7"} {
		if !strings.Contains(keys, want+"\n") && !strings.HasSuffix(keys, want) {
			t.Errorf("no key %s in:\n%s", want, keys)
		}
	}

	// A refresh token is its tenant's, and stays usable there after it was tried elsewhere.
	for name, ctx := range map[string]context.Context{"at tenant_b": b, "without a tenant": none} {
		if _, err := iss.Refresh(ctx, ta.RefreshToken); !errors.Is(err, ErrRefreshInvalid) {
			t.Errorf("tenant_a's refresh token %s: %v, want ErrRefreshInvalid", name, err)
		}
	}
	ta2, err := iss.Refresh(a, ta.RefreshToken)
	if err != nil {
		t.Fatalf("tenant_a's refresh token at tenant_a: %v", err)
	}
	if id, err := ver.Verify(a, ta2.AccessToken); err != nil || id.Tenant != "tenant_a" || id.SID != ida.SID {
		t.Fatalf("the refreshed token: %+v %v", id, err)
	}

	// RevokeAll ends the sessions of the request's tenant's principal, nobody else's.
	if err := iss.RevokeAll(a, RealmMember, 7, "disabled"); err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(a, ta2.AccessToken); !errors.Is(err, ErrSessionRevoked) || RevokeReason(err) != "disabled" {
		t.Errorf("tenant_a after RevokeAll: %v", err)
	}
	if _, err := ver.Verify(b, tb.AccessToken); err != nil {
		t.Errorf("tenant_b after tenant_a's RevokeAll: %v", err)
	}
	if _, err := ver.Verify(none, tn.AccessToken); err != nil {
		t.Errorf("the login without a tenant after tenant_a's RevokeAll: %v", err)
	}

	// Logout ends the session the tokens name, under its own tenant's keys.
	if err := iss.Logout(b, tb.RefreshToken, tb.AccessToken); err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(b, tb.AccessToken); !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("tenant_b after logout: %v", err)
	}
	if srv.Exists("auth:sess:t:tenant_b:member:7") {
		t.Error("tenant_b's current-session key survived the logout")
	}
	if _, err := ver.Verify(none, tn.AccessToken); err != nil {
		t.Errorf("the login without a tenant after tenant_b's logout: %v", err)
	}
}

// A second login of the same principal still replaces the first, within its tenant.
func TestSingleSessionWithinATenant(t *testing.T) {
	iss, ver, _ := setup(t)
	a := tenantCtx(t, "tenant_a")
	first, err := iss.Login(a, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	second, err := iss.Login(a, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(a, first.AccessToken); !errors.Is(err, ErrSessionRevoked) || RevokeReason(err) != ReasonReplaced {
		t.Errorf("the first login after the second: %v", err)
	}
	if _, err := ver.Verify(a, second.AccessToken); err != nil {
		t.Errorf("the second login: %v", err)
	}
}

// A replayed refresh token revokes the sessions of the principal it was of,
// also when the replay is presented under another tenant.
func TestRefreshReplayRevokesTheOwningTenant(t *testing.T) {
	iss, ver, _ := setup(t)
	a, b := tenantCtx(t, "tenant_a"), tenantCtx(t, "tenant_b")
	ta, err := iss.Login(a, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	tb, err := iss.Login(b, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	rotated, err := iss.Refresh(a, ta.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := iss.Refresh(b, ta.RefreshToken); !errors.Is(err, ErrRefreshReplayed) {
		t.Fatalf("the retired token again: %v", err)
	}
	if _, err := ver.Verify(a, rotated.AccessToken); !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("tenant_a's session after the replay: %v", err)
	}
	if _, err := ver.Verify(b, tb.AccessToken); err != nil {
		t.Errorf("tenant_b's session after a replay of tenant_a's token: %v", err)
	}
}

// What an RPC service checks a claimed login with carries the tenant too.
func TestTokenCheckerReturnsTheTenant(t *testing.T) {
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { rdb.Close() })
	iss, err := NewIssuer(Config{Enabled: true, Issuer: "shop", PrivateKey: priv}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	tok, err := iss.Login(tenantCtx(t, "tenant_a"), RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	chk, err := NewTokenChecker([]string{pub}, "shop")
	if err != nil {
		t.Fatal(err)
	}
	id, err := chk.Check(tok.AccessToken)
	if err != nil || id.Tenant != "tenant_a" || id.UID != 7 {
		t.Fatalf("Check: %+v %v", id, err)
	}
	plain, err := iss.Login(context.Background(), RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := chk.Check(plain.AccessToken); err != nil || id.Tenant != "" {
		t.Fatalf("Check of a token without a tenant: %+v %v", id, err)
	}
}

// A logout is the request's tenant's, like a login: handed another tenant's
// tokens it ends nothing of that tenant's. Before, tenant_b's tokens sent to
// tenant_a's logout ended tenant_b's session, deleted its refresh token and
// blacklisted its access token.
func TestLogoutIsOfTheRequestsTenant(t *testing.T) {
	iss, ver, srv := setup(t)
	a, b, none := tenantCtx(t, "tenant_a"), tenantCtx(t, "tenant_b"), context.Background()
	tb, err := iss.Login(b, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	tn, err := iss.Login(none, RealmMember, 7)
	if err != nil {
		t.Fatal(err)
	}
	keysBefore := strings.Join(srv.Keys(), "\n")

	for name, c := range map[string]struct {
		ctx             context.Context
		refresh, access string
	}{
		"tenant_b's tokens at tenant_a":        {a, tb.RefreshToken, tb.AccessToken},
		"tenant_b's refresh token at tenant_a": {a, tb.RefreshToken, ""},
		"tenant_b's access token at tenant_a":  {a, "", tb.AccessToken},
		"tenant_b's tokens without a tenant":   {none, tb.RefreshToken, tb.AccessToken},
		"tokens without a tenant at tenant_a":  {a, tn.RefreshToken, tn.AccessToken},
	} {
		if err := iss.Logout(c.ctx, c.refresh, c.access); err != nil {
			t.Errorf("%s: %v, want the answer for tokens nobody knows", name, err)
		}
	}
	if got := strings.Join(srv.Keys(), "\n"); got != keysBefore {
		t.Errorf("a logout under another tenant changed the keys:\nbefore:\n%s\nafter:\n%s", keysBefore, got)
	}
	if _, err := ver.Verify(b, tb.AccessToken); err != nil {
		t.Errorf("tenant_b's session after logouts under other tenants: %v", err)
	}
	if _, err := ver.Verify(none, tn.AccessToken); err != nil {
		t.Errorf("the session without a tenant after a logout under tenant_a: %v", err)
	}
	// The refresh token was not consumed either.
	tb2, err := iss.Refresh(b, tb.RefreshToken)
	if err != nil {
		t.Fatalf("tenant_b's refresh token after logouts under other tenants: %v", err)
	}

	// Under its own tenant the logout does what it always did.
	if err := iss.Logout(b, tb2.RefreshToken, tb2.AccessToken); err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(b, tb2.AccessToken); !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("tenant_b after its own logout: %v", err)
	}
	if err := iss.Logout(none, tn.RefreshToken, tn.AccessToken); err != nil {
		t.Fatal(err)
	}
	if _, err := ver.Verify(none, tn.AccessToken); !errors.Is(err, ErrSessionRevoked) {
		t.Errorf("the session without a tenant after its own logout: %v", err)
	}
}

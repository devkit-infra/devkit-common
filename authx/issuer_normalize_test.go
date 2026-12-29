package authx

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
)

func TestIssuerWhitespaceNormalized(t *testing.T) {
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { rdb.Close() })
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, configured, env string }{
		{"configured", " \tshop\n", "other"},
		{"environment", "", "  shop \n"},
		{"blank configured", "   ", " shop "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AUTH_JWT_ISSUER", tc.env)
			cfg := Config{Enabled: true, Issuer: tc.configured, PrivateKey: priv, PublicKeys: []string{pub}, Realm: RealmMember}
			iss, err := NewIssuer(cfg, rdb)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			tk, err := iss.Login(ctx, RealmMember, 42)
			if err != nil {
				t.Fatal(err)
			}
			parsed, _, err := jwt.NewParser().ParseUnverified(tk.AccessToken, &jwt.RegisteredClaims{})
			if err != nil {
				t.Fatal(err)
			}
			if got, _ := parsed.Claims.GetIssuer(); got != "shop" {
				t.Fatalf("issued issuer = %q", got)
			}
			ver, err := NewVerifier(cfg, rdb)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ver.Verify(ctx, tk.AccessToken); err != nil {
				t.Fatalf("verify: %v", err)
			}
			checker, err := NewTokenChecker([]string{pub}, tc.configured)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := checker.Check(tk.AccessToken); err != nil {
				t.Fatalf("check: %v", err)
			}
		})
	}
}

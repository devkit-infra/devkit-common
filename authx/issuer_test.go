package authx

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRequiredIssuer(t *testing.T) {
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { rdb.Close() })
	priv, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Enabled: true, PrivateKey: priv, Realm: RealmMember}

	for _, missing := range []string{"", "  "} {
		t.Setenv("AUTH_JWT_ISSUER", "")
		cfg.Issuer = missing
		if err := cfg.Validate(false); err == nil || !strings.Contains(err.Error(), "auth.issuer") {
			t.Errorf("Validate(%q) = %v, want missing issuer", missing, err)
		}
		if _, err := NewIssuer(cfg, rdb); err == nil {
			t.Errorf("NewIssuer accepted issuer %q", missing)
		}
		if _, err := NewVerifier(cfg, rdb); err == nil {
			t.Errorf("NewVerifier accepted issuer %q", missing)
		}
		if _, err := NewTokenChecker([]string{pub}, missing); err == nil {
			t.Errorf("NewTokenChecker accepted issuer %q", missing)
		}
	}
	if err := (Config{}).Validate(false); err != nil {
		t.Errorf("disabled auth: %v", err)
	}

	t.Setenv("AUTH_JWT_ISSUER", "from-env")
	cfg.Issuer = ""
	iss, err := NewIssuer(cfg, rdb)
	if err != nil {
		t.Fatal(err)
	}
	if iss.cfg.Issuer != "from-env" {
		t.Errorf("environment issuer = %q", iss.cfg.Issuer)
	}
	cfg.Issuer = "shop"
	ver, err := NewVerifier(cfg, rdb)
	if err != nil {
		t.Fatal(err)
	}
	if ver.cfg.Issuer != "shop" {
		t.Errorf("configured issuer = %q, want precedence over environment", ver.cfg.Issuer)
	}
	checker, err := NewTokenChecker([]string{pub}, "")
	if err != nil {
		t.Fatal(err)
	}
	if checker.issuer != "from-env" {
		t.Errorf("checker issuer = %q", checker.issuer)
	}
}

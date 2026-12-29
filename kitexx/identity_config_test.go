package kitexx

import (
	"context"
	"strings"
	"testing"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func clearIdentityEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"AUTH_JWT_ISSUER", "AUTH_JWT_PUBLIC_KEY", "IDENTITY_CHECK", "IDENTITY_REQUIRE_LOGIN",
		"SERVICE_IDENTITY", "SERVICE_IDENTITY_DIR", "SERVICE_IDENTITY_AUDIENCE"} {
		t.Setenv(k, "")
	}
}

func TestRequiredIdentityConfiguration(t *testing.T) {
	zlogtest.Discard(t)
	clearIdentityEnv(t)
	_, pub, err := authx.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	c := newFakeCluster(t)

	// Disabled features need none of the values.
	if err := validateIdentityConfig(Config{}); err != nil {
		t.Fatalf("disabled: %v", err)
	}
	if p := clientTokenPathOf(Config{}); p != "" {
		t.Fatalf("unconfigured client reads %q", p)
	}
	called := false
	_ = ClientServiceToken(ServiceIdentityConfig{})(func(ctx context.Context, req, resp any) error {
		called = true
		return nil
	})(context.Background(), nil, nil)
	if !called {
		t.Fatal("unconfigured client did not pass the call through")
	}

	auth := Config{Auth: authx.Config{Enabled: true}}
	if _, err := NewRuntime(auth); err == nil || !strings.Contains(err.Error(), "auth.issuer") {
		t.Errorf("runtime without auth issuer: %v", err)
	}

	// A deployment may enable the checks through the environment alone.
	t.Setenv("IDENTITY_CHECK", IdentityLog)
	t.Setenv("AUTH_JWT_PUBLIC_KEY", pub)
	if _, err := IdentityCheck(IdentityConfig{}); err == nil || !strings.Contains(err.Error(), "identity.issuer") {
		t.Errorf("identity without issuer: %v", err)
	}
	if _, err := NewRuntime(Config{}); err == nil || !strings.Contains(err.Error(), "identity.issuer") {
		t.Errorf("runtime without identity issuer: %v", err)
	}
	t.Setenv("AUTH_JWT_ISSUER", "shop")
	if _, err := IdentityCheck(IdentityConfig{}); err != nil {
		t.Errorf("identity with environment issuer: %v", err)
	}
	if err := validateIdentityConfig(auth); err != nil {
		t.Errorf("auth with environment issuer: %v", err)
	}

	t.Setenv("SERVICE_IDENTITY", IdentityLog)
	cfg := c.cfg
	cfg.Dir, cfg.Audience = "", ""
	for _, tc := range []struct {
		name, dir, audience, want string
	}{
		{"both missing", "", "", "service_identity.dir"},
		{"directory missing", "", "shop-rpc", "service_identity.dir"},
		{"audience missing", c.dir, "", "service_identity.audience"},
	} {
		x := cfg
		x.Dir, x.Audience = tc.dir, tc.audience
		if _, err := ServiceIdentityCheck(x); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
		if _, err := NewRuntime(Config{ServiceIdentity: x}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: runtime: %v", tc.name, err)
		}
	}

	t.Setenv("SERVICE_IDENTITY_DIR", c.dir)
	t.Setenv("SERVICE_IDENTITY_AUDIENCE", "sportsbook-rpc")
	if _, err := ServiceIdentityCheck(cfg); err != nil {
		t.Errorf("service identity with environment values: %v", err)
	}
	if err := validateIdentityConfig(Config{ServiceIdentity: cfg}); err != nil {
		t.Errorf("runtime with environment values: %v", err)
	}
	explicit := ServiceIdentityConfig{Dir: "/configured", Audience: "configured"}
	if explicit.dir() != "/configured" || explicit.audience() != "configured" {
		t.Error("environment overrode explicit service identity configuration")
	}

	// A caller whose own server check is off still sends its token when a
	// directory is configured.
	t.Setenv("SERVICE_IDENTITY", IdentityOff)
	if p := clientTokenPathOf(Config{}); p != c.dir+"/rpc-token" {
		t.Errorf("client token path = %q", p)
	}
}

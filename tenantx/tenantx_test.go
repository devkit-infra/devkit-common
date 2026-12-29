package tenantx

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/bytedance/gopkg/cloud/metainfo"
)

func TestTenantInContext(t *testing.T) {
	ctx := context.Background()
	if ID(ctx) != "" {
		t.Fatal("a context without a tenant names one")
	}
	ctx, err := With(ctx, "tenant_a")
	if err != nil || ID(ctx) != "tenant_a" {
		t.Fatalf("With: %q %v", ID(ctx), err)
	}
	// It travels like the login: a persistent value, which the TTHeader carries to the next service.
	if v, ok := metainfo.GetPersistentValue(ctx, Key); !ok || v != "tenant_a" {
		t.Fatalf("persistent value: %q %v", v, ok)
	}
	if ID(Without(ctx)) != "" {
		t.Fatal("Without left the tenant")
	}

	for _, bad := range []string{"", "Tenant", "a b", "a:b", "-a", "_a", "a/b", "租户", "a\nb", strings.Repeat("a", 64)} {
		if Valid(bad) {
			t.Errorf("Valid(%q)", bad)
		}
		if _, err := With(context.Background(), bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("With(%q): %v", bad, err)
		}
		// A value somebody else wrote into the metainfo is not a tenant either.
		if got := ID(metainfo.WithPersistentValue(context.Background(), Key, bad)); got != "" {
			t.Errorf("ID with %q in the metainfo = %q", bad, got)
		}
	}
	for _, good := range []string{"a", "0", "tenant-a", "tenant_a", "a1", strings.Repeat("a", 63)} {
		if !Valid(good) {
			t.Errorf("!Valid(%q)", good)
		}
	}
}

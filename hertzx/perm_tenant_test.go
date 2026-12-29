package hertzx

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
)

func TestPermissionCacheDynamicTenantChecks(t *testing.T) {
	s, err := tenantx.Build(map[string]string{"a.example.com": "tenant_a", "b.example.com": "tenant_b"})
	if err != nil {
		t.Fatal(err)
	}
	prev := tenantx.Current()
	tenantx.Install(tenantx.NewManager(s))
	t.Cleanup(func() { tenantx.Install(prev) })

	loads := 0
	c := &PermissionCache{ttl: time.Minute, entries: map[string]permEntry{}, load: func(_ context.Context, id authx.Identity) ([]string, error) {
		loads++
		return []string{id.TenantID}, nil
	}}
	a := tenantx.With(context.Background(), "tenant_a")
	b := tenantx.With(context.Background(), "tenant_b")
	idA := authx.Identity{Realm: authx.RealmAdmin, UID: 1, TenantID: "tenant_a"}

	if p, err := c.Points(a, idA); err != nil || len(p) != 1 || p[0] != "tenant_a" {
		t.Fatalf("matching tenant: %v %v", p, err)
	}
	if _, err := c.Points(b, idA); !errors.Is(err, authx.ErrTenantMismatch) {
		t.Errorf("mismatched tenant: %v", err)
	}
	if _, err := c.Points(context.Background(), idA); !errors.Is(err, authx.ErrTenantMismatch) {
		t.Errorf("missing context tenant: %v", err)
	}
	if _, err := c.Points(context.Background(), authx.Identity{Realm: authx.RealmAdmin, UID: 1}); !errors.Is(err, authx.ErrTenantMismatch) {
		t.Errorf("no tenant at all: %v", err)
	}
	if loads != 1 {
		t.Errorf("refused requests loaded permissions: %d loads", loads)
	}
	if p, err := c.Points(b, authx.Identity{Realm: authx.RealmAdmin, UID: 1}); err != nil || len(p) != 1 || p[0] != "tenant_b" {
		t.Errorf("identity without tenant: %v %v", p, err)
	}

	tenantx.Install(nil)
	if _, err := c.Points(context.Background(), authx.Identity{Realm: authx.RealmAdmin, UID: 1}); err != nil {
		t.Errorf("static mode: %v", err)
	}
}

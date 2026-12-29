package starrocksx

import (
	"context"
	"errors"
	"testing"

	"github.com/devkit-infra/devkit-common/tenantx"
)

// One deployment, several tenants: `:tenant` is the tenant of the query's
// request, and a query for nobody is refused before it reaches the database.
func TestTenantOfTheQuery(t *testing.T) {
	per := &Client{perRequest: true}
	a, _ := tenantx.With(context.Background(), "tenant_a")
	b, _ := tenantx.With(context.Background(), "tenant_b")
	for ctx, want := range map[context.Context]string{a: "tenant_a", b: "tenant_b"} {
		tenant, err := per.tenantOf(ctx)
		if err != nil || tenant != want {
			t.Fatalf("tenantOf: %q %v, want %q", tenant, err, want)
		}
		_, args, err := per.prepareFor(tenant, "SELECT COUNT(*) FROM bet WHERE tenant_id = :tenant AND status = ?", []any{1})
		if err != nil || len(args) != 2 || args[0] != want {
			t.Fatalf("prepareFor(%s): %v %v", want, args, err)
		}
	}
	if _, err := per.tenantOf(context.Background()); !errors.Is(err, ErrNoRequestTenant) {
		t.Fatalf("a query without a tenant: %v", err)
	}
	var n int64
	if err := per.QueryRow(context.Background(), &n, "SELECT COUNT(*) FROM bet WHERE tenant_id = :tenant"); !errors.Is(err, ErrNoRequestTenant) {
		t.Fatalf("QueryRow without a tenant: %v", err)
	}

	// One tenant, one deployment: the handle's tenant, whatever the ctx says.
	own := &Client{tenant: "tenant_a"}
	for _, ctx := range []context.Context{context.Background(), b} {
		if tenant, err := own.tenantOf(ctx); err != nil || tenant != "tenant_a" {
			t.Fatalf("a handle bound to tenant_a: %q %v", tenant, err)
		}
	}
	if _, err := Open(context.Background(), Target{Addr: "127.0.0.1:1", DB: "d", User: "u"}, Config{}, ""); err == nil {
		t.Fatal("Open without a tenant")
	}
}

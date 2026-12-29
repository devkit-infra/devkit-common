package testx

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/delayx"
	"github.com/devkit-infra/devkit-common/kafkax"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/tenantx"
)

func tenant(t *testing.T, id string) context.Context {
	t.Helper()
	ctx, err := tenantx.With(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

// One deployment, several tenants: what leaves a request for later (an event,
// an outbox row, a delayed task) is the tenant's of that request, and the
// handler that runs later runs as that tenant.
func TestTenantTravelsThroughEventsAndTasks(t *testing.T) {
	if os.Getenv(DSNEnv) == "" {
		t.Skip(DSNEnv + " not set")
	}
	rt := New(t, "order", WithMySQL(""), WithTopics("events.order"), WithTenantPerRequest())
	if !rt.Config.Tenant.PerRequest() {
		t.Fatal("the runtime is not in tenant.mode request")
	}
	a, b, none := tenant(t, "tenant_a"), tenant(t, "tenant_b"), context.Background()

	// --- events
	type seen struct{ typ, envelope, ctx string }
	var mu sync.Mutex
	var got []seen
	rt.Kafka.Subscribe("events.order", func(ctx context.Context, ev *kafkax.Event) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, seen{ev.Type, ev.TenantID, tenantx.ID(ctx)})
		return nil
	})
	rt.Start()

	if err := rt.Kafka.Publish(none, "events.order", "1", "nobody", nil); !errors.Is(err, kafkax.ErrNoTenant) {
		t.Fatalf("Publish without a tenant: %v", err)
	}
	if err := rt.Kafka.Publish(a, "events.order", "1", "direct", nil); err != nil {
		t.Fatal(err)
	}
	err := rt.DB.Transaction(func(tx *gorm.DB) error {
		if err := rt.Kafka.PublishTx(none, tx, "events.order", "2", "nobody", nil); !errors.Is(err, kafkax.ErrNoTenant) {
			t.Errorf("PublishTx without a tenant: %v", err)
		}
		return rt.Kafka.PublishTx(b, tx, "events.order", "2", "queued", nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	want := map[string]string{"direct": "tenant_a", "queued": "tenant_b"}
	if len(got) != 2 {
		t.Fatalf("handled events: %+v", got)
	}
	for _, s := range got {
		if s.envelope != want[s.typ] || s.ctx != want[s.typ] {
			t.Errorf("event %s: envelope tenant %q, handler ran as %q, want %q", s.typ, s.envelope, s.ctx, want[s.typ])
		}
	}
	mu.Unlock()

	// --- delayed tasks: two tenants use the same key
	ran := map[string]int{}
	rt.Delay.Handle("order.cancel", func(ctx context.Context, task *delayx.Task) error {
		ran[tenantx.ID(ctx)+"/"+task.Tenant]++
		return nil
	})
	past := time.Now().Add(-time.Second)
	if _, err := rt.Delay.Schedule(none, rt.DB, "order.cancel", "A1", past, nil); !errors.Is(err, delayx.ErrNoTenant) {
		t.Fatalf("Schedule without a tenant: %v", err)
	}
	for _, ctx := range []context.Context{a, b} {
		if _, err := rt.Delay.Schedule(ctx, rt.DB, "order.cancel", "A1", past, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := rt.Delay.Cancel(none, rt.DB, "order.cancel", "A1"); !errors.Is(err, delayx.ErrNoTenant) {
		t.Fatalf("Cancel without a tenant: %v", err)
	}
	// tenant_a cancels its order A1; tenant_b's order A1 is another order.
	if n, err := rt.Delay.Cancel(a, rt.DB, "order.cancel", "A1"); err != nil || n != 1 {
		t.Fatalf("tenant_a's Cancel: %d %v, want 1", n, err)
	}
	if n := rt.RunDue(); n != 1 || ran["tenant_b/tenant_b"] != 1 || len(ran) != 1 {
		t.Fatalf("RunDue: %d tasks, ran %v; want tenant_b's task, run as tenant_b", n, ran)
	}
	if _, err := rt.Delay.Schedule(a, rt.DB, "order.cancel", "A2", past, nil); err != nil {
		t.Fatal(err)
	}
	if n, err := rt.Delay.Abort(b, rt.DB, "order.cancel", "A2"); err != nil || n != 0 {
		t.Fatalf("tenant_b aborting tenant_a's task: %d %v", n, err)
	}
	if n, err := rt.Delay.Abort(a, rt.DB, "order.cancel", "A2"); err != nil || n != 1 {
		t.Fatalf("tenant_a aborting its own task: %d %v", n, err)
	}

	// A task that names no tenant (from before the mode) is nobody's: it does not run for everybody.
	if err := rt.DB.Exec("INSERT INTO delayed_task (kind, task_key, run_at, payload) VALUES ('order.cancel', 'old', ?, 'null')", past).Error; err != nil {
		t.Fatal(err)
	}
	rt.RunDue()
	var status, lastErr string
	if err := rt.DB.Raw("SELECT status, last_error FROM delayed_task WHERE task_key = 'old'").Row().Scan(&status, &lastErr); err != nil {
		t.Fatal(err)
	}
	if len(ran) != 1 || status == delayx.StatusDone || lastErr == "" {
		t.Fatalf("a task without a tenant: ran %v, status %s, last_error %q", ran, status, lastErr)
	}
}

// One tenant, one deployment: nothing is written to the tenant columns, so
// tables made before them work unchanged; with tenant.mode request the
// framework adds the columns where it may alter the database.
func TestTenantColumnsAreOnlyNeededPerRequest(t *testing.T) {
	if os.Getenv(DSNEnv) == "" {
		t.Skip(DSNEnv + " not set")
	}
	rt := New(t, "order", WithFreshDatabase(), WithTopics("events.order"))
	for _, q := range []string{"ALTER TABLE outbox DROP COLUMN tenant_id", "ALTER TABLE delayed_task DROP COLUMN tenant_id"} {
		if err := rt.DB.Exec(q).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.EnsureFrameworkTables(); err != nil {
		t.Fatalf("tables from before the tenant columns, mode deployment: %v", err)
	}
	ran := 0
	rt.Delay.Handle("order.cancel", func(ctx context.Context, task *delayx.Task) error { ran++; return nil })
	if _, err := rt.Delay.Schedule(context.Background(), rt.DB, "order.cancel", "A1", time.Now().Add(-time.Second), nil); err != nil {
		t.Fatalf("Schedule on a table without tenant_id: %v", err)
	}
	if rt.RunDue() != 1 || ran != 1 {
		t.Fatalf("RunDue on a table without tenant_id: ran %d", ran)
	}
	rt.Start()
	err := rt.DB.Transaction(func(tx *gorm.DB) error {
		return rt.Kafka.PublishTx(context.Background(), tx, "events.order", "A1", "order.cancelled", nil)
	})
	if err != nil {
		t.Fatalf("PublishTx on a table without tenant_id: %v", err)
	}
	if ev := rt.WaitEvent("events.order", "order.cancelled", 5*time.Second); ev.TenantID != "test" {
		t.Fatalf("the event's tenant in mode deployment: %q, want the deployment's", ev.TenantID)
	}

	rt.Config.Tenant.Mode = kitexx.TenantPerRequest
	if err := rt.EnsureFrameworkTables(); err != nil {
		t.Fatal(err)
	}
	m := rt.DB.Migrator()
	if !m.HasColumn(&kafkax.OutboxRow{}, "tenant_id") || !m.HasColumn(&delayx.Task{}, "tenant_id") {
		t.Fatal("tenant.mode request did not add the tenant columns")
	}
	// Where the framework may not alter the database it says what is missing.
	if err := rt.DB.Exec("ALTER TABLE outbox DROP COLUMN tenant_id").Error; err != nil {
		t.Fatal(err)
	}
	off := false
	rt.Config.MySQL.AutoMigrate = &off
	if err := rt.EnsureFrameworkTables(); err == nil || !contains(err.Error(), "outbox.tenant_id") {
		t.Fatalf("auto migrate off: %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

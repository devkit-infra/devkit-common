package delayx

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestDynamicDDLContainsTenantColumn(t *testing.T) {
	ddl := DynamicDDL()
	if !strings.Contains(ddl, "tenant_id") || !strings.Contains(ddl, "idx_delayed_task_tenant") {
		t.Fatalf("DynamicDDL missing tenant_id column or index: %s", ddl)
	}
	if !strings.Contains(TenantColumn, "tenant_id") {
		t.Fatalf("TenantColumn missing tenant_id: %s", TenantColumn)
	}
}

func TestDynamicTenantScheduler(t *testing.T) {
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	zlogtest.Discard(t)
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	for _, q := range []string{"DROP DATABASE IF EXISTS delayx_tenant_test", "CREATE DATABASE delayx_tenant_test"} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS delayx_tenant_test")
	db, err := gorm.Open(mysql.Open(root+"delayx_tenant_test?parseTime=true&charset=utf8mb4"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(DynamicDDL()).Error; err != nil {
		t.Fatal(err)
	}

	snap, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n  b.example.com: tenant_b\n")
	if err != nil {
		t.Fatal(err)
	}
	mgr := tenantx.NewManager(snap)
	tenantx.Install(mgr)
	defer tenantx.Uninstall(mgr)

	s := New(db, Config{PollInterval: config.Duration(50 * time.Millisecond), Batch: 10, MaxAttempts: 2, Timeout: config.Duration(time.Second)}, "order")

	var gotTenant atomic.Value
	var hadUID atomic.Bool
	s.Handle("order.expire", func(ctx context.Context, task *Task) error {
		gotTenant.Store(tenantx.Get(ctx))
		if _, ok := metainfo.GetPersistentValue(ctx, "UID"); ok {
			hadUID.Store(true)
		}
		return nil
	})

	// Schedule without tenant fails.
	if _, err := s.Schedule(context.Background(), db, "order.expire", "NO_TENANT", time.Now(), nil); err == nil {
		t.Fatal("Schedule without tenant should fail in dynamic mode")
	}
	// Schedule with unknown tenant fails.
	badCtx := tenantx.With(context.Background(), "tenant_unknown")
	if _, err := s.Schedule(badCtx, db, "order.expire", "BAD_TENANT", time.Now(), nil); err == nil {
		t.Fatal("Schedule with unknown tenant should fail in dynamic mode")
	}

	// Schedule with valid tenant + user identity; handler must receive tenant_a without UID.
	ctxA := tenantx.With(context.Background(), "tenant_a")
	ctxA = metainfo.WithPersistentValue(ctxA, "UID", "42")
	idA, err := s.Schedule(ctxA, db, "order.expire", "ORD-1", time.Now().Add(-time.Second), nil)
	if err != nil {
		t.Fatalf("Schedule valid tenant: %v", err)
	}

	// Dynamic Cancel/Abort without tenant must fail.
	if _, err := s.Cancel(context.Background(), db, "order.expire", "ORD-1"); err == nil {
		t.Fatal("Cancel without tenant should fail in dynamic mode")
	}
	if _, err := s.Abort(context.Background(), db, "order.expire", "ORD-1"); err == nil {
		t.Fatal("Abort without tenant should fail in dynamic mode")
	}

	// Cross-tenant Cancel isolation: tenant_b cancelling ORD-1 must not cancel tenant_a's task.
	ctxB := tenantx.With(context.Background(), "tenant_b")
	if n, err := s.Cancel(ctxB, db, "order.expire", "ORD-1"); err != nil || n != 0 {
		t.Fatalf("cross-tenant cancel: n=%d err=%v", n, err)
	}

	if _, err := s.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, _ := gotTenant.Load().(string); got != "tenant_a" {
		t.Fatalf("handler tenant = %q, want tenant_a", got)
	}
	if hadUID.Load() {
		t.Fatal("handler received leaked UID")
	}
	var row Task
	if err := db.First(&row, idA).Error; err != nil || row.Status != StatusDone || row.TenantID != "tenant_a" {
		t.Fatalf("task row: status=%q tenant=%q err=%v", row.Status, row.TenantID, err)
	}

	// Task belonging to a disabled/removed tenant must fail immediately without running handler.
	idB, err := s.Schedule(ctxB, db, "order.expire", "ORD-B", time.Now().Add(-time.Second), nil)
	if err != nil {
		t.Fatal(err)
	}
	onlyA, err := tenantx.Parse("domains:\n  a.example.com: tenant_a\n")
	if err != nil {
		t.Fatal(err)
	}
	_ = mgr.Apply(onlyA, nil)
	if _, err := s.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.First(&row, idB).Error; err != nil || row.Status != StatusFailed {
		t.Fatalf("disabled tenant task: status=%q err=%v", row.Status, err)
	}

	// When tenant mapping becomes unavailable (ErrUnavailable), the task is deferred for retry rather than failed.
	idRetry, err := s.Schedule(ctxA, db, "order.expire", "ORD-RETRY", time.Now().Add(-time.Second), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = mgr.Apply(nil, tenantx.ErrEmpty)
	if _, err := s.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.First(&row, idRetry).Error; err != nil || row.Status != StatusPending || row.Attempts != 1 {
		t.Fatalf("unavailable tenant task: status=%q attempts=%d err=%v", row.Status, row.Attempts, err)
	}
	// Restore mapping, pull run_at forward, and verify the deferred task completes.
	_ = mgr.Apply(onlyA, nil)
	db.Model(&Task{}).Where("id = ?", idRetry).Update("run_at", time.Now().Add(-time.Second))
	if _, err := s.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.First(&row, idRetry).Error; err != nil || row.Status != StatusDone {
		t.Fatalf("recovered tenant task: status=%q err=%v", row.Status, err)
	}
}

func TestStaticLegacyTableWithQueryFields(t *testing.T) {
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	zlogtest.Discard(t)
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	for _, q := range []string{"DROP DATABASE IF EXISTS delayx_static_test", "CREATE DATABASE delayx_static_test"} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS delayx_static_test")
	db, err := gorm.Open(mysql.Open(root+"delayx_static_test?parseTime=true&charset=utf8mb4"), &gorm.Config{
		Logger:      logger.Discard,
		QueryFields: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Static DDL has no tenant_id column.
	if err := db.Exec(DDL).Error; err != nil {
		t.Fatal(err)
	}
	s := New(db, Config{PollInterval: config.Duration(50 * time.Millisecond), Batch: 10, MaxAttempts: 2, Timeout: config.Duration(time.Second)}, "order")
	var ran atomic.Int32
	s.Handle("order.static", func(ctx context.Context, task *Task) error {
		ran.Add(1)
		return nil
	})
	// Verify Cancel and Abort on a static legacy table without tenant_id.
	if _, err := s.Schedule(context.Background(), db, "order.static", "S_CANCEL", time.Now().Add(time.Minute), nil); err != nil {
		t.Fatalf("static Schedule for Cancel: %v", err)
	}
	if n, err := s.Cancel(context.Background(), db, "order.static", "S_CANCEL"); err != nil || n != 1 {
		t.Fatalf("static Cancel: n=%d err=%v", n, err)
	}
	if _, err := s.Schedule(context.Background(), db, "order.static", "S_ABORT", time.Now().Add(time.Minute), nil); err != nil {
		t.Fatalf("static Schedule for Abort: %v", err)
	}
	if n, err := s.Abort(context.Background(), db, "order.static", "S_ABORT"); err != nil || n != 1 {
		t.Fatalf("static Abort: n=%d err=%v", n, err)
	}

	id, err := s.Schedule(context.Background(), db, "order.static", "S1", time.Now().Add(-time.Second), nil)
	if err != nil {
		t.Fatalf("static Schedule: %v", err)
	}
	if _, err := s.RunOnce(context.Background()); err != nil {
		t.Fatalf("static RunOnce: %v", err)
	}
	if ran.Load() != 1 {
		t.Fatalf("static ran=%d, want 1", ran.Load())
	}
	var got Task
	if err := db.Omit("TenantID").First(&got, id).Error; err != nil || got.Status != StatusDone {
		t.Fatalf("static row: status=%q err=%v", got.Status, err)
	}
}

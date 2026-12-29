package kafkax

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func dynamicEventTenants(t *testing.T) *tenantx.Manager {
	t.Helper()
	zlogtest.Discard(t)
	s, err := tenantx.Build(map[string]string{"a.example.com": "tenant_a", "b.example.com": "tenant_b"})
	if err != nil {
		t.Fatal(err)
	}
	m := tenantx.NewManager(s)
	tenantx.Install(m)
	t.Cleanup(func() { tenantx.Uninstall(m) })
	return m
}

type seenEvent struct {
	key, context, envelope string
}

func TestDynamicTenantEvents(t *testing.T) {
	m := dynamicEventTenants(t)
	cl := cluster(t, "events.tenant", "events.tenant.dlq")
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, Config{Enabled: true}, "notify", "static")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	c.SetDedupe(rdb)

	got := make(chan seenEvent, 20)
	c.Subscribe("events.tenant", func(ctx context.Context, ev *Event) error {
		got <- seenEvent{ev.Key, tenantx.Get(ctx), ev.TenantID}
		return nil
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(context.Background(), "events.tenant", "none", "x", map[string]int{}); err == nil {
		t.Fatal("published an event without a tenant")
	}
	for _, id := range []string{"tenant_a", "tenant_b"} {
		ctx := tenantx.With(context.Background(), id)
		if err := c.Publish(ctx, "events.tenant", id, "x", map[string]int{}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case e := <-got:
			if e.context != e.key || e.envelope != e.key {
				t.Errorf("event %+v", e)
			}
			seen[e.key] = true
		case <-time.After(15 * time.Second):
			t.Fatal("timed out waiting for events")
		}
	}

	record := func(id, tenant, header string) *kgo.Record {
		b, _ := json.Marshal(Event{ID: id, Type: "x", TenantID: tenant, Data: json.RawMessage(`{}`)})
		r := &kgo.Record{Topic: "events.tenant", Value: b}
		if header != "" {
			r.Headers = append(r.Headers, kgo.RecordHeader{Key: TenantHeader, Value: []byte(header)})
		}
		return r
	}
	calls := 0
	h := func(ctx context.Context, ev *Event) error {
		calls++
		if tenantx.Get(ctx) != ev.TenantID {
			t.Errorf("context %q, event %q", tenantx.Get(ctx), ev.TenantID)
		}
		return nil
	}
	other := tenantx.With(context.Background(), "tenant_b")
	for _, id := range []string{"tenant_a", "tenant_b", "tenant_a"} {
		if err := c.process(other, record("same", id, id), h); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 {
		t.Errorf("dedupe across tenants: %d calls, want 2", calls)
	}
	for name, r := range map[string]*kgo.Record{
		"missing":  record("m", "", ""),
		"unknown":  record("u", "tenant_x", "tenant_x"),
		"mismatch": record("h", "tenant_a", "tenant_b"),
	} {
		if err := c.process(other, r, h); err == nil {
			t.Errorf("%s tenant accepted", name)
		}
	}
	if calls != 2 {
		t.Errorf("refused events reached the handler: %d", calls)
	}

	s := m.Load()
	_ = m.Apply(nil, tenantx.ErrEmpty)
	r := record("later", "tenant_a", "tenant_a")
	if err := c.process(context.Background(), r, h); !errors.Is(err, tenantx.ErrUnavailable) {
		t.Errorf("empty mapping: %v", err)
	}
	if c.handle(context.Background(), r, h) {
		t.Error("event committed while the mapping was empty")
	}
	_ = m.Apply(s, nil)
	if !c.handle(context.Background(), r, h) || calls != 3 {
		t.Errorf("event not handled after recovery: %d", calls)
	}
}

func TestDynamicTenantOutbox(t *testing.T) {
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	dynamicEventTenants(t)
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	for _, q := range []string{"DROP DATABASE IF EXISTS kafkax_tenant_outbox", "CREATE DATABASE kafkax_tenant_outbox"} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS kafkax_tenant_outbox")
	db, err := gorm.Open(mysql.Open(root+"kafkax_tenant_outbox?parseTime=true&charset=utf8mb4"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if sqlDB, err := db.DB(); err == nil {
		defer sqlDB.Close()
	}

	cl := cluster(t, "events.tenant")
	cfg := Config{Enabled: true, Brokers: cl.ListenAddrs()}
	c, err := Open(context.Background(), cfg.Static(), cfg, "wallet", "static")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	for i, ddl := range [][]string{{DynamicOutboxDDL()}, {OutboxDDL, OutboxTenantColumn}} {
		if err := db.Exec("DROP TABLE IF EXISTS outbox").Error; err != nil {
			t.Fatal(err)
		}
		for _, q := range ddl {
			if err := db.Exec(q).Error; err != nil {
				t.Fatalf("schema %d: %v", i, err)
			}
		}
	}
	if err := c.PublishTx(context.Background(), db, "events.tenant", "none", "x", map[string]int{}); err == nil {
		t.Fatal("queued an event without a tenant")
	}
	for _, id := range []string{"tenant_a", "tenant_b"} {
		ctx := tenantx.With(context.Background(), id)
		if err := c.PublishTx(ctx, db, "events.tenant", id, "x", map[string]int{"n": 1}); err != nil {
			t.Fatal(err)
		}
	}
	var rows []OutboxRow
	if err := db.Order("id").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].TenantID != "tenant_a" || rows[1].TenantID != "tenant_b" {
		t.Fatalf("outbox rows: %+v", rows)
	}

	got := make(chan seenEvent, 10)
	c.Subscribe("events.tenant", func(ctx context.Context, ev *Event) error {
		got <- seenEvent{ev.Key, tenantx.Get(ctx), ev.TenantID}
		return nil
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.StartOutbox(context.Background(), db, OutboxConfig{PollInterval: config.Duration(50 * time.Millisecond), Batch: 10, PublishTimeout: config.Duration(time.Second)})
	defer c.StopOutbox()
	for i := 0; i < 2; i++ {
		select {
		case e := <-got:
			if e.context != e.key || e.envelope != e.key {
				t.Errorf("relayed event %+v", e)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("timed out waiting for outbox events")
		}
	}
}

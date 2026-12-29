package kafkax

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestStaticOutboxRelayWithoutTenantColumn(t *testing.T) {
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		if os.Getenv("TESTX_REQUIRE_MYSQL") == "1" {
			t.Fatal("MYSQL_TEST_DSN_ROOT not set")
		}
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	zlogtest.Discard(t)
	prev := tenantx.Current()
	tenantx.Install(nil)
	t.Cleanup(func() { tenantx.Install(prev) })

	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("kafkax_static_outbox_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec("DROP DATABASE IF EXISTS " + name)
	db, err := gorm.Open(mysql.Open(root+name+"?parseTime=true&charset=utf8mb4"), &gorm.Config{Logger: logger.Discard, QueryFields: true})
	if err != nil {
		t.Fatal(err)
	}
	if sqlDB, err := db.DB(); err == nil {
		defer sqlDB.Close()
	}
	if err := db.Exec(OutboxDDL).Error; err != nil {
		t.Fatal(err)
	}
	cl := cluster(t, "events.static")
	cfg := Config{Enabled: true, Brokers: cl.ListenAddrs()}
	c, err := Open(context.Background(), cfg.Static(), cfg, "wallet", "static")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	if err := c.PublishTx(ctx, db, "events.static", "k", "x", map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	n, err := c.relayBatch(ctx, db, 10)
	if err != nil {
		t.Fatalf("static relay on a table without tenant_id: %v", err)
	}
	if n != 1 {
		t.Fatalf("relayed %d rows, want 1", n)
	}
	var sent int64
	if err := db.Table("outbox").Where("sent_at IS NOT NULL").Count(&sent).Error; err != nil {
		t.Fatal(err)
	}
	if sent != 1 {
		t.Fatalf("%d rows marked sent", sent)
	}
}

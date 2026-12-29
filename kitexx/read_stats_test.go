package kitexx

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	gomysql "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/mysqlx"
	"github.com/devkit-infra/devkit-common/redisx"
)

func readStatsConfig(t *testing.T) (Config, *sql.DB) {
	t.Helper()
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		if os.Getenv("TESTX_REQUIRE_MYSQL") == "1" {
			t.Fatal("TESTX_REQUIRE_MYSQL=1 but MYSQL_TEST_DSN_ROOT is not set")
		}
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	dsn, err := gomysql.ParseDSN(root)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("g5_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE `" + name + "`"); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		RunShutdownHooks()
		_, _ = admin.Exec("DROP DATABASE IF EXISTS `" + name + "`")
		_ = admin.Close()
	})
	t.Setenv("APP_ENV", "local")
	on, off := true, false
	var cfg Config
	cfg.Service.Name = name
	cfg.RegistryDisabled = true
	cfg.Log.Output = &bytes.Buffer{}
	cfg.MySQL = mysqlx.Config{Enabled: true, Addr: dsn.Addr, DB: name, User: dsn.User, Password: dsn.Passwd, AutoMigrate: &on}
	cfg.Delay.Enabled = &off
	return cfg, admin
}

type testProxy struct {
	ln     net.Listener
	mu     sync.Mutex
	conns  []net.Conn
	closed bool
}

func newTestProxy(t *testing.T, target string) *testProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &testProxy{ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				c.Close()
				continue
			}
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				c.Close()
				up.Close()
				return
			}
			p.conns = append(p.conns, c, up)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(up, c); up.Close(); c.Close() }()
			go func() { _, _ = io.Copy(c, up); up.Close(); c.Close() }()
		}
	}()
	t.Cleanup(p.close)
	return p
}

func (p *testProxy) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	_ = p.ln.Close()
	for _, c := range p.conns {
		_ = c.Close()
	}
}

func isClosedDB(t *testing.T, db *gorm.DB) bool {
	t.Helper()
	s, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	err = s.Ping()
	return err != nil && strings.Contains(err.Error(), "database is closed")
}

func TestRuntimeReadDB(t *testing.T) {
	cfg, _ := readStatsConfig(t)

	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rt.ReadDB == nil {
		t.Fatal("without read_addr, ReadDB must still be initialized")
	}
	primarySQL, err := rt.DB.DB()
	if err != nil {
		t.Fatal(err)
	}
	readSQL, err := rt.ReadDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	if primarySQL != readSQL {
		t.Fatal("without read_addr, ReadDB must share the primary *sql.DB pool")
	}
	if err := rt.ReadDB.Exec("CREATE TABLE should_fail (id INT PRIMARY KEY)").Error; !errors.Is(err, mysqlx.ErrReadOnly) {
		t.Fatalf("without read_addr, ReadDB write returned %v, want ErrReadOnly", err)
	}
	if err := closeMySQL(rt.DB, rt.ReadDB); err != nil {
		t.Fatalf("closing a shared handle: %v", err)
	}
	RunShutdownHooks()

	proxy := newTestProxy(t, cfg.MySQL.Addr)
	cfg.MySQL.ReadAddr = proxy.ln.Addr().String()
	cfg.MySQL.ReadMaxOpen = 4
	rt, err = NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rt.ReadDB == rt.DB {
		t.Fatal("configured replica must have its own handle")
	}
	if err := rt.DB.Exec("CREATE TABLE items (id INT PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}
	var n int
	if err := rt.ReadDB.Raw("SELECT COUNT(*) FROM items").Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if err := rt.ReadDB.Exec("INSERT INTO items VALUES (1)").Error; err == nil {
		t.Fatal("replica accepted a write")
	}
	proxy.close()
	if err := rt.ReadDB.Raw("SELECT COUNT(*) FROM items").Scan(&n).Error; err == nil {
		t.Fatal("a failed replica must return an error")
	}
	if err := rt.DB.Raw("SELECT COUNT(*) FROM items").Scan(&n).Error; err != nil {
		t.Fatalf("primary: %v", err)
	}
	RunShutdownHooks()
	if !isClosedDB(t, rt.DB) || !isClosedDB(t, rt.ReadDB) {
		t.Fatal("shutdown did not close both pools")
	}

	// The proxy is still down: start-up fails and closes the primary.
	if _, err := NewRuntime(cfg); err == nil || !strings.Contains(err.Error(), "read replica") {
		t.Fatalf("start with unavailable replica: %v", err)
	}
}

func TestRuntimeReadDBDisabled(t *testing.T) {
	var cfg Config
	cfg.Service.Name = "order"
	cfg.RegistryDisabled = true
	cfg.Log.Output = &bytes.Buffer{}
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer RunShutdownHooks()
	if rt.ReadDB != nil {
		t.Fatal("mysql disabled: ReadDB stays nil")
	}
	if _, err := rt.NewStatBuffer(StatBufferOptions{StatBufferOptions: redisx.StatBufferOptions{Name: "views"}}); err == nil {
		t.Fatal("StatBuffer without databases succeeded")
	}
}

func statsRuntime(t *testing.T) *Runtime {
	t.Helper()
	cfg, _ := readStatsConfig(t)
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		addr = miniredis.RunT(t).Addr()
	}
	cfg.Redis = redisx.Config{Enabled: true, Addr: addr}
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func statValue(t *testing.T, db *gorm.DB, buffer, key string) int64 {
	t.Helper()
	var v int64
	if err := db.Raw("SELECT COALESCE(SUM(value), 0) FROM stat_counters WHERE buffer_name = ? AND stat_key = ?", buffer, key).Scan(&v).Error; err != nil {
		t.Fatal(err)
	}
	return v
}

func TestRuntimeStatBufferShutdown(t *testing.T) {
	rt := statsRuntime(t)
	ctx := context.Background()
	b, err := rt.NewStatBuffer(StatBufferOptions{StatBufferOptions: redisx.StatBufferOptions{
		Name: "views", FlushInterval: time.Hour, Threshold: 1000,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Add(ctx, "A", 2); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(ctx, "a", 3); err != nil {
		t.Fatal(err)
	}
	// Service cleanup may still record statistics.
	OnShutdown("service records a last view", func() error { return b.Incr(ctx, "A") })

	primary, read := rt.DB, rt.ReadDB
	// Inspect the database through a separate connection after shutdown.
	check, err := sql.Open("mysql", rt.mysql.target.DSN())
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()

	RunShutdownHooks()
	var a, lower int64
	if err := check.QueryRow("SELECT COALESCE(SUM(value),0) FROM stat_counters WHERE buffer_name = ? AND stat_key = 'A'", b.Name()).Scan(&a); err != nil {
		t.Fatal(err)
	}
	if err := check.QueryRow("SELECT COALESCE(SUM(value),0) FROM stat_counters WHERE buffer_name = ? AND stat_key = 'a'", b.Name()).Scan(&lower); err != nil {
		t.Fatal(err)
	}
	if a != 3 || lower != 3 {
		t.Fatalf("shutdown flush: A=%d a=%d", a, lower)
	}
	if !isClosedDB(t, primary) || !isClosedDB(t, read) {
		t.Fatal("database still open")
	}
}

func TestStatBufferMySQLIdempotencyAndRollback(t *testing.T) {
	rt := statsRuntime(t)
	ctx := context.Background()
	b, err := rt.NewStatBuffer(StatBufferOptions{StatBufferOptions: redisx.StatBufferOptions{
		Name: "clicks", FlushInterval: time.Hour,
	}})
	if err != nil {
		t.Fatal(err)
	}
	b.Stop()

	// The first delivery commits to MySQL, then reports an error, as if the
	// process stopped before acknowledging Redis.
	lost := true
	sink := func(ctx context.Context, batch redisx.StatBatch) error {
		if err := persistStatBatch(ctx, rt.DB, batch, nil); err != nil {
			return err
		}
		if lost {
			lost = false
			return errors.New("acknowledgement lost")
		}
		return nil
	}
	direct, err := redisx.NewStatBuffer(rt.Redis, redisx.StatBufferOptions{Name: "clicks"}, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := direct.Add(ctx, "x", 4); err != nil {
		t.Fatal(err)
	}
	if err := direct.Flush(ctx); err == nil {
		t.Fatal("expected the simulated failure")
	}
	if err := direct.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if v := statValue(t, rt.DB, b.Name(), "x"); v != 4 {
		t.Fatalf("retry applied the batch again: %d", v)
	}

	// A failing counter write rolls back the batch id as well.
	batch := redisx.StatBatch{ID: "0123456789abcdef0123456789abcdef", Buffer: b.Name(), Values: map[string]int64{"x": 6}}
	err = persistStatBatch(ctx, rt.DB, batch, func(_ context.Context, tx *gorm.DB, batch redisx.StatBatch) error {
		if err := tx.Exec("UPDATE stat_counters SET value = value + 100 WHERE buffer_name = ?", batch.Buffer).Error; err != nil {
			return err
		}
		return errors.New("write failed")
	})
	if err == nil {
		t.Fatal("expected custom write failure")
	}
	var n int64
	if err := rt.DB.Raw("SELECT COUNT(*) FROM stat_buffer_batches WHERE batch_id = ?", batch.ID).Scan(&n).Error; err != nil || n != 0 {
		t.Fatalf("batch id survived rollback: %d %v", n, err)
	}
	if v := statValue(t, rt.DB, b.Name(), "x"); v != 4 {
		t.Fatalf("counter survived rollback: %d", v)
	}

	// Concurrent deliveries of one batch apply it once.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := persistStatBatch(ctx, rt.DB, batch, nil); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if v := statValue(t, rt.DB, b.Name(), "x"); v != 10 {
		t.Fatalf("concurrent delivery: %d, want 10", v)
	}

	// A large batch is written in several statements of one transaction.
	large := redisx.StatBatch{ID: "fedcba9876543210fedcba9876543210", Buffer: b.Name(), Values: map[string]int64{}}
	for i := 0; i < 1201; i++ {
		large.Values[fmt.Sprintf("k%d", i)] = 1
	}
	if err := persistStatBatch(ctx, rt.DB, large, nil); err != nil {
		t.Fatal(err)
	}
	if err := rt.DB.Raw("SELECT COUNT(*) FROM stat_counters WHERE buffer_name = ?", b.Name()).Scan(&n).Error; err != nil || n != 1202 {
		t.Fatalf("large batch: %d %v", n, err)
	}
}

func TestStatBufferRequiresTablesWithoutAutoMigrate(t *testing.T) {
	rt := statsRuntime(t)
	off := false
	rt.Config.MySQL.AutoMigrate = &off
	opts := StatBufferOptions{StatBufferOptions: redisx.StatBufferOptions{Name: "views"}}
	if _, err := rt.NewStatBuffer(opts); err == nil || !strings.Contains(err.Error(), "--migrate") {
		t.Fatalf("missing tables: %v", err)
	}
	for _, ddl := range []string{StatBatchesDDL, StatCountersDDL} {
		if err := rt.DB.Exec(ddl).Error; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := rt.NewStatBuffer(opts); err != nil {
		t.Fatal(err)
	}
}

func TestStatBufferShutdownOrder(t *testing.T) {
	list := []namedHook{
		{stage: StageInfra, name: "mysql"},
		{stage: StageInfra, name: "flush", beforeInfra: true},
		{stage: StageInfra, name: "redis"},
		{stage: StageService, name: "service"},
		{stage: StageWorkers, name: "workers"},
		{stage: StageInfra, name: "metrics", last: true},
	}
	var got []string
	for _, h := range orderedHooks(list) {
		got = append(got, h.name)
	}
	if want := "workers,service,flush,redis,mysql,metrics"; strings.Join(got, ",") != want {
		t.Fatalf("order = %v, want %s", got, want)
	}
}

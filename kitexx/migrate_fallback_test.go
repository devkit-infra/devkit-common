package kitexx

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/devkit-infra/devkit-common/mysqlx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestMigrationRefusesFallbackBeforeConnecting(t *testing.T) {
	zlogtest.Discard(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var connections atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			connections.Add(1)
			_ = c.Close()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		<-done
	})

	conf := filepath.Join(t.TempDir(), "conf")
	if err := os.MkdirAll(filepath.Join(conf, "nacos"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "000001_init.up.sql"), []byte("CREATE TABLE thing (id INT);"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", conf)
	t.Setenv("APP_ENV", "prod")
	t.Setenv(TenantEnv, "tenant_a")
	t.Setenv("MIGRATE_TEST_PW", "secret")

	for _, missing := range []string{"password", "address"} {
		t.Run(missing, func(t *testing.T) {
			offlineMu.Lock()
			previous := offline
			offline = nil
			offlineMu.Unlock()
			t.Cleanup(func() {
				offlineMu.Lock()
				offline = previous
				offlineMu.Unlock()
			})
			infra := fmt.Sprintf("mysql:\n  platform:\n    addr: %q\n    db: platform\n    user: root\n    password_env: MIGRATE_TEST_PW\n", l.Addr().String())
			if missing == "password" {
				infra += fmt.Sprintf("  tenant_a:\n    addr: %q\n", l.Addr().String())
				t.Setenv(mysqlx.DefaultServicePasswordEnv, "")
			} else {
				t.Setenv(mysqlx.DefaultServicePasswordEnv, "service-secret")
			}
			if err := os.WriteFile(filepath.Join(conf, "nacos", "infra.yaml"), []byte(infra), 0o644); err != nil {
				t.Fatal(err)
			}
			cfg := Config{RegistryDisabled: true}
			cfg.Service.Name = "ser-order"
			cfg.Log.Level = "error"
			cfg.MySQL = mysqlx.Config{Enabled: true, Source: mysqlx.SourceService}
			for _, command := range []string{"--migrate", "--migrate-baseline=1", "--migrate-resolve=1:applied", "--migrate-resolve=1:retry"} {
				c, err := parseMigrationArgs([]string{command, "--migrate-dir", dir})
				if err != nil {
					t.Fatal(err)
				}
				err = runMigration(context.Background(), cfg, c)
				if err == nil || !strings.Contains(err.Error(), "migration refused") || !strings.Contains(err.Error(), "mysql.source: platform") {
					t.Errorf("%s: got %v, want fallback refusal", command, err)
				}
			}
		})
	}
	if n := connections.Load(); n != 0 {
		t.Errorf("refused migrations opened %d database connections", n)
	}
}

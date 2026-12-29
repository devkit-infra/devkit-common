package kitexx

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/mysqlx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestParseMigrationArgs(t *testing.T) {
	for _, args := range [][]string{
		{"--migrate"},
		{"--migrate", "--migrate-dir", "/tmp/sql"},
		{"--migrate-dir=/tmp/sql", "--migrate", "--migrate-lock-timeout=5s"},
		{"--migrate-baseline=0"},
		{"--migrate-resolve=3:applied"},
		{"--migrate-resolve", "3:retry"},
	} {
		c, err := parseMigrationArgs(args)
		if err != nil || !c.active {
			t.Errorf("%v: active=%v err=%v", args, c.active, err)
		}
	}
	for _, args := range [][]string{
		{"--migrate-dir=x"},
		{"--migrate", "--migrate-dir"},
		{"--migrate", "--migrate-dir="},
		{"--migrate", "--verify"},
		{"--migrate", "--job=x"},
		{"--migrate", "--list-jobs"},
		{"--migrate", "--dlq", "list"},
		{"--migrate", "--migrate-baseline=1"},
		{"--migrate-baseline=-1"},
		{"--migrate-resolve=3"},
		{"--migrate-resolve=3:force"},
		{"--migrate", "--migrate-lock-timeout=0s"},
		{"--migrate=false"},
		{"--migrate-unknown"},
		{"--migrate", "--migrate"},
	} {
		c, err := parseMigrationArgs(args)
		if err == nil || !c.active {
			t.Errorf("%v: active=%v err=%v, want an error", args, c.active, err)
		}
	}
	if c, err := parseMigrationArgs([]string{"--verify"}); c.active || err != nil {
		t.Errorf("--verify treated as migration: %+v %v", c, err)
	}
}

func TestMigrationCommandSources(t *testing.T) {
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		if os.Getenv("TESTX_REQUIRE_MYSQL") == "1" {
			t.Fatal("TESTX_REQUIRE_MYSQL=1 but MYSQL_TEST_DSN_ROOT is not set")
		}
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	zlogtest.Discard(t)
	dsn, err := gomysql.ParseDSN(root)
	if err != nil {
		t.Fatal(err)
	}
	host, port, err := net.SplitHostPort(dsn.Addr)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	execSQL := func(q string, args ...any) {
		t.Helper()
		if _, err := admin.Exec(q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	tenant := fmt.Sprintf("mg%d", time.Now().UnixNano()%1_000_000_000)
	platform, staticDB, shared, own := tenant+"_platform", tenant+"_static", tenant+"_shared", tenant+"_order"
	for _, name := range []string{platform, staticDB, shared, own} {
		execSQL("CREATE DATABASE `" + name + "`")
		t.Cleanup(func() { _, _ = admin.Exec("DROP DATABASE IF EXISTS `" + name + "`") })
	}
	execSQL("CREATE USER '" + own + "'@'%' IDENTIFIED BY 'migration-test'")
	t.Cleanup(func() { _, _ = admin.Exec("DROP USER IF EXISTS '" + own + "'@'%'") })
	execSQL("GRANT ALL ON `" + own + "`.* TO '" + own + "'@'%'")
	execSQL("CREATE TABLE `" + platform + "`.datasource (tenant_code VARCHAR(32), role VARCHAR(16), kind VARCHAR(16), host VARCHAR(255), port INT, db_name VARCHAR(64), username VARCHAR(64), password_env VARCHAR(64), params VARCHAR(255))")
	execSQL("INSERT INTO `"+platform+"`.datasource VALUES (?, 'tenant', 'mysql', ?, ?, ?, ?, 'MIGRATE_TEST_PW', '')", tenant, host, port, shared, dsn.User)

	service := filepath.Join(t.TempDir(), "ser-order")
	conf := filepath.Join(service, "conf")
	if err := os.MkdirAll(filepath.Join(conf, "nacos"), 0o755); err != nil {
		t.Fatal(err)
	}
	infra := fmt.Sprintf("mysql:\n  platform:\n    addr: %q\n    db: %s\n    user: %s\n    password_env: MIGRATE_TEST_PW\n  %s:\n    addr: %q\n", dsn.Addr, platform, dsn.User, tenant, dsn.Addr)
	if err := os.WriteFile(filepath.Join(conf, "nacos", "infra.yaml"), []byte(infra), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", conf)
	t.Setenv("APP_ENV", "prod")
	t.Setenv(TenantEnv, tenant)
	t.Setenv("MIGRATE_TEST_PW", dsn.Passwd)
	t.Setenv(MigrationExecutorEnv, "release-pipeline")
	offlineMu.Lock()
	previous := offline
	offline = nil
	offlineMu.Unlock()
	t.Cleanup(func() {
		offlineMu.Lock()
		offline = previous
		offlineMu.Unlock()
	})

	dir := filepath.Join(service, "sql")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "000001_init.up.sql"), []byte("CREATE TABLE thing (id INT PRIMARY KEY);"), 0o644); err != nil {
		t.Fatal(err)
	}
	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"service", "--migrate", "--migrate-dir", dir}

	base := Config{RegistryDisabled: true}
	base.Service.Name = "ser-order"
	base.Log.Level = "error"
	// Other infrastructure is enabled but unreachable: a migration must not open it.
	base.Redis.Enabled = true
	base.Redis.Addr = "127.0.0.1:1"

	check := func(db string) {
		t.Helper()
		var version, dirty int
		if err := admin.QueryRow("SELECT version, dirty FROM `"+db+"`.schema_migrations WHERE service = 'ser-order'").Scan(&version, &dirty); err != nil {
			t.Fatalf("%s: %v", db, err)
		}
		if version != 1 || dirty != 0 {
			t.Fatalf("%s: version %d dirty %d", db, version, dirty)
		}
		var executor string
		if err := admin.QueryRow("SELECT executor FROM `" + db + "`.schema_migrations_audit WHERE service = 'ser-order'").Scan(&executor); err != nil {
			t.Fatal(err)
		}
		if executor != "release-pipeline" {
			t.Fatalf("executor %q", executor)
		}
	}

	static := base
	static.MySQL = mysqlx.Config{Enabled: true, Addr: dsn.Addr, DB: staticDB, User: dsn.User, Password: dsn.Passwd}
	if code := RunMigrate(static); code != 0 {
		t.Fatalf("static migration exited %d", code)
	}
	check(staticDB)

	plat := base
	plat.MySQL = mysqlx.Config{Enabled: true, Source: mysqlx.SourcePlatform}
	if code := RunMigrate(plat); code != 0 {
		t.Fatalf("platform migration exited %d", code)
	}
	check(shared)

	svc := base
	svc.MySQL = mysqlx.Config{Enabled: true, Source: mysqlx.SourceService}
	t.Setenv(mysqlx.DefaultServicePasswordEnv, "migration-test")
	if code := RunMigrate(svc); code != 0 {
		t.Fatalf("service migration exited %d", code)
	}
	check(own)

	// Without its own password, NewRuntime may still fall back, but migrations must not.
	t.Setenv(mysqlx.DefaultServicePasswordEnv, "")
	c, err := parseMigrationArgs(os.Args[1:])
	if err != nil {
		t.Fatal(err)
	}
	if err := runMigration(context.Background(), svc, c); err == nil || !strings.Contains(err.Error(), "mysql.source: platform") {
		t.Fatalf("service fallback: %v", err)
	}
	check(shared)
	if res, err := mysqlTarget(context.Background(), svc); err != nil || res.rule != mysqlRuleFallback || res.target.DB != shared {
		t.Fatalf("runtime fallback: %+v, %v", res, err)
	}

	if code := RunMigrate(base); code != 1 {
		t.Fatalf("disabled MySQL exited %d", code)
	}
}

// TestMigrationTakeoverHelper is the child process of TestMigrationRefusedInTakeover:
// the takeover marker is read once per process.
func TestMigrationTakeoverHelper(t *testing.T) {
	if os.Getenv("DEVKIT_TEST_MIGRATION_TAKEOVER") != "1" {
		return
	}
	if config.Takeover() == nil {
		fmt.Println("marker not detected")
		os.Exit(3)
	}
	os.Args = []string{"service", "--migrate"}
	os.Exit(RunMigrate(Config{}))
}

func TestMigrationRefusedInTakeover(t *testing.T) {
	service := filepath.Join(t.TempDir(), "ser-order")
	for _, d := range []string{"conf", ".devkit"} {
		if err := os.MkdirAll(filepath.Join(service, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	marker, err := json.Marshal(config.TakeoverMarker{Version: config.TakeoverVersion, Service: "ser-order", Env: "dev", Heartbeat: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(service, filepath.FromSlash(config.TakeoverFile)), marker, 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestMigrationTakeoverHelper$")
	cmd.Env = append(os.Environ(), "DEVKIT_TEST_MIGRATION_TAKEOVER=1", "APP_ENV=local", "CONF_DIR="+filepath.Join(service, "conf"))
	out, err := cmd.CombinedOutput()
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 1 || !strings.Contains(string(out), "migrations are refused in takeover mode") {
		t.Fatalf("takeover migration: err=%v output=%s", err, out)
	}
}

// The post-deploy check asks about this service's migrations: the record
// table is shared by the services of a database, and one service's dirty
// migration is not another's failed deployment.
func TestVerifyMigrationsCleanIsPerService(t *testing.T) {
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		if os.Getenv("TESTX_REQUIRE_MYSQL") == "1" {
			t.Fatal("TESTX_REQUIRE_MYSQL=1 but MYSQL_TEST_DSN_ROOT is not set")
		}
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	zlogtest.Discard(t)
	dsn, err := gomysql.ParseDSN(root)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := fmt.Sprintf("verify_migrations_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE `" + name + "`"); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec("DROP DATABASE IF EXISTS `" + name + "`")
	ctx := context.Background()
	db, err := mysqlx.Open(ctx, mysqlx.Target{Addr: dsn.Addr, DB: name, User: dsn.User, Password: dsn.Passwd}, mysqlx.Config{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer mysqlx.Close(db)

	if err := migrationsClean(ctx, db, "ser-order"); err != nil {
		t.Fatalf("no record table: %v", err)
	}
	// Another tool's table: version and dirty, no service.
	if err := db.Exec("CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty BOOLEAN NOT NULL)").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO schema_migrations VALUES (3, 1)").Error; err != nil {
		t.Fatal(err)
	}
	if err := migrationsClean(ctx, db, "ser-order"); err == nil || !strings.Contains(err.Error(), "dirty") {
		t.Fatalf("another tool's dirty record: %v", err)
	}
	if err := db.Exec("DROP TABLE schema_migrations").Error; err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "000001_fail.up.sql"), []byte("INSERT INTO missing_table VALUES (1);"), 0o644); err != nil {
		t.Fatal(err)
	}
	target := mysqlx.Target{Addr: dsn.Addr, DB: name, User: dsn.User, Password: dsn.Passwd}
	if _, err := mysqlx.Migrate(ctx, target, mysqlx.MigrationOptions{Service: "ser-member", Dir: dir}); err == nil {
		t.Fatal("the failing migration succeeded")
	}
	if err := migrationsClean(ctx, db, "ser-member"); err == nil || !strings.Contains(err.Error(), "dirty") {
		t.Fatalf("the service whose migration failed: %v", err)
	}
	if err := migrationsClean(ctx, db, "ser-order"); err != nil {
		t.Fatalf("a service that shares the database: %v", err)
	}
}

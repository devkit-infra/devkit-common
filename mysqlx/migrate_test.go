package mysqlx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
)

var migrationDBSeq atomic.Int64

type migrationFixture struct {
	t       *testing.T
	db      *sql.DB
	target  Target
	dir     string
	service string
}

// as is the same database seen by another service, with its own directory.
func (f *migrationFixture) as(service string) *migrationFixture {
	g := *f
	g.service, g.dir = service, f.t.TempDir()
	return &g
}

// lockSQL is the name of the service's migration lock, computed by MySQL.
func (f *migrationFixture) lockSQL() string {
	return "CONCAT('devkit-migrate-', LEFT(SHA2(CONCAT(DATABASE(), '/" + f.service + "'), 256), 40))"
}

func newMigrationFixture(t *testing.T) *migrationFixture {
	t.Helper()
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		if os.Getenv("TESTX_REQUIRE_MYSQL") == "1" {
			t.Fatal("TESTX_REQUIRE_MYSQL=1 but MYSQL_TEST_DSN_ROOT is not set")
		}
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	cfg, err := gomysql.ParseDSN(root)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	name := fmt.Sprintf("test_migrate_%d_%d", time.Now().UnixNano()%1_000_000_000_000, migrationDBSeq.Add(1))
	if _, err := admin.Exec("CREATE DATABASE `" + name + "` CHARACTER SET utf8mb4"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec("DROP DATABASE IF EXISTS `" + name + "`") })
	dbCfg := cfg.Clone()
	dbCfg.DBName = name
	dbCfg.MultiStatements = true
	db, err := sql.Open("mysql", dbCfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &migrationFixture{
		t: t, db: db, dir: t.TempDir(), service: "svc",
		target: Target{Addr: cfg.Addr, DB: name, User: cfg.User, Password: cfg.Passwd},
	}
}

func (f *migrationFixture) file(name, body string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(body), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func (f *migrationFixture) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.db.Exec(q, args...); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
}

func (f *migrationFixture) run(o MigrationOptions) (MigrationResult, error) {
	o.Dir = f.dir
	if o.Service == "" {
		o.Service = f.service
	}
	if o.Executor == "" {
		o.Executor = "test-runner"
	}
	return Migrate(context.Background(), f.target, o)
}

func (f *migrationFixture) mustRun(o MigrationOptions) MigrationResult {
	f.t.Helper()
	r, err := f.run(o)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

func (f *migrationFixture) state(version int64, dirty bool) {
	f.t.Helper()
	var v int64
	var d bool
	err := f.db.QueryRow("SELECT version, dirty FROM schema_migrations WHERE service = ?", f.service).Scan(&v, &d)
	if version == 0 && !dirty && errors.Is(err, sql.ErrNoRows) {
		return
	}
	if err != nil {
		f.t.Fatal(err)
	}
	if v != version || d != dirty {
		f.t.Fatalf("schema_migrations of %s = (%d, dirty %v), want (%d, dirty %v)", f.service, v, d, version, dirty)
	}
}

func (f *migrationFixture) count(q string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.db.QueryRow(q, args...).Scan(&n); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
	return n
}

func TestLoadMigrationsOrder(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("10_last.up.sql", "SELECT 10;")
	write("000001_init.up.sql", "SELECT 1;")
	write("2_second.up.sql", "SELECT 2;")
	write("3.up.sql", "SELECT 3;")
	write("10_last.down.sql", "SELECT 0;")
	write("README.md", "notes")
	got, err := LoadMigrations(dir)
	if err != nil {
		t.Fatal(err)
	}
	var versions []string
	for _, m := range got {
		versions = append(versions, fmt.Sprint(m.Version))
		if len(m.Checksum) != 64 {
			t.Errorf("checksum %q", m.Checksum)
		}
	}
	if strings.Join(versions, ",") != "1,2,3,10" {
		t.Fatalf("order %v", versions)
	}
	for _, bad := range []struct{ name, body string }{
		{"000002_duplicate.up.sql", "SELECT 1;"},
		{"init.up.sql", "SELECT 1;"},
		{"000000_zero.up.sql", "SELECT 1;"},
		{"99999999999999999999_big.up.sql", "SELECT 1;"},
		{"11_empty.up.sql", " \n"},
	} {
		write(bad.name, bad.body)
		if _, err := LoadMigrations(dir); err == nil {
			t.Errorf("%s accepted", bad.name)
		}
		if err := os.Remove(filepath.Join(dir, bad.name)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadMigrations(t.TempDir()); err == nil {
		t.Error("empty directory accepted")
	}
}

func TestMigrateAppliesAndAudits(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("000010_seed.up.sql", "INSERT INTO thing VALUES (2, 'two; still two');")
	f.file("000001_init.up.sql", "CREATE TABLE thing (id BIGINT PRIMARY KEY, name VARCHAR(32));\nINSERT INTO thing VALUES (1, 'one');\n")
	f.file("000001_init.down.sql", "DROP TABLE thing;")

	var locked int
	r := f.mustRun(MigrationOptions{OnApplied: func(AppliedMigration) {
		// Another connection cannot take the lock while the command runs.
		var owner sql.NullInt64
		q := "SELECT IS_USED_LOCK(" + f.lockSQL() + ")"
		if err := f.db.QueryRow(q).Scan(&owner); err != nil {
			t.Error(err)
		}
		if owner.Valid {
			locked++
		}
	}})
	if r.Version != 10 || len(r.Applied) != 2 || r.Applied[0].Version != 1 || r.Applied[1].Version != 10 {
		t.Fatalf("result %+v", r)
	}
	if locked != 2 {
		t.Fatalf("lock observed %d times", locked)
	}
	f.state(10, false)
	if n := f.count("SELECT COUNT(*) FROM schema_migrations_audit WHERE executor = 'test-runner' AND status = 'applied' AND action = 'apply' AND CHAR_LENGTH(checksum) = 64 AND duration_ms >= 0 AND finished_at IS NOT NULL"); n != 2 {
		t.Fatalf("audit rows %d", n)
	}
	if n := f.count("SELECT IS_FREE_LOCK(" + f.lockSQL() + ")"); n != 1 {
		t.Fatal("lock not released")
	}
	if r := f.mustRun(MigrationOptions{}); len(r.Applied) != 0 || r.Version != 10 {
		t.Fatalf("second run %+v", r)
	}

	f.file("5_late.up.sql", "SELECT 1;")
	if _, err := f.run(MigrationOptions{}); err == nil || !strings.Contains(err.Error(), "older than") {
		t.Fatalf("out-of-order migration: %v", err)
	}
	_ = os.Remove(filepath.Join(f.dir, "5_late.up.sql"))

	f.file("000010_seed.up.sql", "INSERT INTO thing VALUES (3, 'changed');")
	if _, err := f.run(MigrationOptions{}); err == nil || !strings.Contains(err.Error(), "has changed") {
		t.Fatalf("changed migration: %v", err)
	}
	_ = os.Remove(filepath.Join(f.dir, "000010_seed.up.sql"))
	if _, err := f.run(MigrationOptions{}); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("missing migration: %v", err)
	}
}

func TestMigrateDirtyRequiresExplicitResolution(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("000001_init.up.sql", "CREATE TABLE thing (id BIGINT PRIMARY KEY);")
	f.file("000002_broken.up.sql", "CREATE TABLE partial (id BIGINT PRIMARY KEY); INSERT INTO missing_table VALUES (1);")
	f.file("000003_after.up.sql", "CREATE TABLE after_fix (id BIGINT PRIMARY KEY);")

	_, err := f.run(MigrationOptions{})
	if !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("want dirty error, got %v", err)
	}
	f.state(2, true)
	if n := f.count("SELECT COUNT(*) FROM schema_migrations_audit WHERE version = 2 AND status = 'failed' AND error IS NOT NULL"); n != 1 {
		t.Fatalf("failed audit rows %d", n)
	}
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("dirty database continued: %v", err)
	}
	if _, err := f.run(MigrationOptions{Resolve: ResolveRetry, ResolveVersion: 1}); err == nil {
		t.Fatal("resolved the wrong version")
	}
	v := int64(2)
	if _, err := f.run(MigrationOptions{Baseline: &v}); err == nil {
		t.Fatal("baseline cleared a dirty state")
	}

	f.exec("DROP TABLE partial")
	f.file("000002_broken.up.sql", "CREATE TABLE partial (id BIGINT PRIMARY KEY);")
	f.mustRun(MigrationOptions{Resolve: ResolveRetry, ResolveVersion: 2})
	f.state(1, false)
	if n := f.count("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'partial'"); n != 0 {
		t.Fatal("resolution executed SQL")
	}
	f.mustRun(MigrationOptions{})
	f.state(3, false)

	f.file("000004_manual.up.sql", "CREATE TABLE manual_fix (id BIGINT PRIMARY KEY); SELECT * FROM missing_table;")
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("want dirty, got %v", err)
	}
	f.mustRun(MigrationOptions{Resolve: ResolveApplied, ResolveVersion: 4})
	f.state(4, false)
	if r := f.mustRun(MigrationOptions{}); len(r.Applied) != 0 {
		t.Fatalf("resolved migration ran again: %+v", r)
	}
}

func TestMigrateFirstVersionRetry(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("1_init.up.sql", "SELECT * FROM missing_table;")
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("want dirty, got %v", err)
	}
	f.mustRun(MigrationOptions{Resolve: ResolveRetry, ResolveVersion: 1})
	f.state(0, false)
	f.file("1_init.up.sql", "CREATE TABLE thing (id INT);")
	f.mustRun(MigrationOptions{})
	f.state(1, false)
}

func TestMigrateExternalBaseline(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("000001_init.up.sql", "CREATE TABLE thing (id BIGINT PRIMARY KEY);")
	f.file("000002_more.up.sql", "ALTER TABLE thing ADD COLUMN name VARCHAR(32);")
	f.exec("CREATE TABLE thing (id BIGINT PRIMARY KEY)")
	f.exec("CREATE TABLE schema_migrations (version bigint not null primary key, dirty boolean not null)")
	f.exec("INSERT INTO schema_migrations VALUES (1, 1)")

	one, two, zero := int64(1), int64(2), int64(0)
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("external dirty: %v", err)
	}
	if _, err := f.run(MigrationOptions{Baseline: &one}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("baseline of external dirty: %v", err)
	}
	f.exec("UPDATE schema_migrations SET dirty = 0")
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrBaselineRequired) {
		t.Fatalf("external records: %v", err)
	}
	if n := f.count("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'schema_migrations_audit'"); n != 0 {
		t.Fatal("refusal created the audit table")
	}
	for _, bad := range []*int64{&two, &zero} {
		if _, err := f.run(MigrationOptions{Baseline: bad}); err == nil {
			t.Fatalf("baseline %d accepted", *bad)
		}
	}
	f.mustRun(MigrationOptions{Baseline: &one})
	f.state(1, false)
	if n := f.count("SELECT COUNT(*) FROM schema_migrations_audit WHERE action = 'baseline' AND version = 1"); n != 1 {
		t.Fatalf("baseline audit %d", n)
	}
	if _, err := f.run(MigrationOptions{Baseline: &one}); err == nil {
		t.Fatal("second baseline accepted")
	}
	r := f.mustRun(MigrationOptions{})
	if len(r.Applied) != 1 || r.Version != 2 {
		t.Fatalf("after baseline %+v", r)
	}
}

func TestMigrateOtherToolBaseline(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("000001_init.up.sql", "CREATE TABLE thing (id BIGINT PRIMARY KEY);")
	f.exec("CREATE TABLE flyway_schema_history (version VARCHAR(50))")
	f.exec("INSERT INTO flyway_schema_history VALUES ('1')")
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrBaselineRequired) {
		t.Fatalf("flyway records: %v", err)
	}
	zero := int64(0)
	f.mustRun(MigrationOptions{Baseline: &zero})
	f.mustRun(MigrationOptions{})
	f.state(1, false)
}

func TestMigrateConcurrent(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("000001_init.up.sql", "CREATE TABLE thing (id BIGINT PRIMARY KEY); INSERT INTO thing VALUES (1);")
	f.file("000002_more.up.sql", "SELECT SLEEP(0.2); INSERT INTO thing VALUES (2);")

	var wg sync.WaitGroup
	var applied atomic.Int64
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := f.run(MigrationOptions{})
			applied.Add(int64(len(r.Applied)))
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if applied.Load() != 2 {
		t.Fatalf("applied %d migrations, want 2", applied.Load())
	}
	f.state(2, false)

	ctx := context.Background()
	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "DO GET_LOCK("+f.lockSQL()+", 0)"); err != nil {
		t.Fatal(err)
	}
	_, err = f.run(MigrationOptions{LockTimeout: 100 * time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "another migration") {
		t.Fatalf("lock timeout: %v", err)
	}
	_, _ = conn.ExecContext(ctx, "DO RELEASE_ALL_LOCKS()")
}

func TestMigrateLostLockAndCancellation(t *testing.T) {
	f := newMigrationFixture(t)
	f.file("000001_init.up.sql", "DO RELEASE_ALL_LOCKS();")
	f.file("000002_more.up.sql", "CREATE TABLE thing (id INT);")
	if _, err := f.run(MigrationOptions{}); !errors.Is(err, ErrMigrationDirty) || !strings.Contains(err.Error(), "lock was lost") {
		t.Fatalf("lost lock: %v", err)
	}
	f.state(1, true)

	g := newMigrationFixture(t)
	g.file("000001_init.up.sql", "SELECT SLEEP(10);")
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := Migrate(ctx, g.target, MigrationOptions{Service: g.service, Dir: g.dir}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("cancelled migration: %v", err)
	}
	g.state(1, true)
}

func TestMigrateRefusedInTakeover(t *testing.T) {
	was := inTakeover
	inTakeover = func() bool { return true }
	t.Cleanup(func() { inTakeover = was })
	_, err := Migrate(context.Background(), Target{}, MigrationOptions{Dir: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "takeover") {
		t.Fatalf("takeover: %v", err)
	}
}

// Services that share a database (mysql.source platform) each have their own
// migrations. The history used to be the database's: the second service to
// migrate was told that the first one's migrations had changed or were
// missing from its directory, and a baseline answered "already managed".
func TestMigrateServicesShareADatabase(t *testing.T) {
	order := newMigrationFixture(t)
	order.service = "ser-order"
	order.file("000001_init.up.sql", "CREATE TABLE orders (id BIGINT PRIMARY KEY);")
	order.file("000002_more.up.sql", "ALTER TABLE orders ADD COLUMN note VARCHAR(32) NULL;")
	if r := order.mustRun(MigrationOptions{}); r.Version != 2 || len(r.Applied) != 2 {
		t.Fatalf("ser-order: %+v", r)
	}

	member := order.as("ser-member")
	member.file("000001_init.up.sql", "CREATE TABLE members (id BIGINT PRIMARY KEY);")
	// The database holds tables and nothing says whether this service's
	// migrations made any of them: it has to be said once.
	_, err := member.run(MigrationOptions{})
	if !errors.Is(err, ErrBaselineRequired) || !strings.Contains(err.Error(), "ser-member") || !strings.Contains(err.Error(), "other services") {
		t.Fatalf("first migration of the second service: %v", err)
	}
	zero := int64(0)
	member.mustRun(MigrationOptions{Baseline: &zero})
	if r := member.mustRun(MigrationOptions{}); r.Version != 1 || len(r.Applied) != 1 {
		t.Fatalf("ser-member: %+v", r)
	}
	member.state(1, false)
	order.state(2, false)
	if n := order.count("SELECT COUNT(*) FROM schema_migrations"); n != 2 {
		t.Fatalf("schema_migrations has %d rows, want one per service", n)
	}

	// Each goes on by itself, and a version of one is not a version of the other.
	member.file("000002_more.up.sql", "ALTER TABLE members ADD COLUMN note VARCHAR(32) NULL;")
	member.file("000003_fail.up.sql", "INSERT INTO missing_table VALUES (1);")
	if _, err := member.run(MigrationOptions{}); !errors.Is(err, ErrMigrationDirty) {
		t.Fatalf("ser-member's failing migration: %v", err)
	}
	member.state(3, true)
	// One service's dirty migration does not stop the other.
	order.file("000003_more.up.sql", "ALTER TABLE orders ADD COLUMN extra INT NULL;")
	if r := order.mustRun(MigrationOptions{}); r.Version != 3 || len(r.Applied) != 1 {
		t.Fatalf("ser-order while ser-member is dirty: %+v", r)
	}
	if _, err := order.run(MigrationOptions{Resolve: ResolveRetry, ResolveVersion: 3}); err == nil {
		t.Fatal("ser-order resolved ser-member's dirty migration")
	}
	member.mustRun(MigrationOptions{Resolve: ResolveRetry, ResolveVersion: 3})
	member.state(2, false)
	order.state(3, false)
	if n := order.count("SELECT COUNT(*) FROM schema_migrations_audit WHERE service = 'ser-member' AND version = 3 AND status = 'failed'"); n != 1 {
		t.Fatalf("ser-member's failure is recorded %d times", n)
	}

	// The lock is the service's too: while ser-order migrates, ser-member does not wait.
	ctx := context.Background()
	conn, err := order.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "DO GET_LOCK("+order.lockSQL()+", 0)"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(ctx, "DO RELEASE_ALL_LOCKS()")
	if _, err := order.run(MigrationOptions{LockTimeout: 100 * time.Millisecond}); err == nil || !strings.Contains(err.Error(), "another migration of service ser-order") {
		t.Fatalf("ser-order under its own lock: %v", err)
	}
	if err := os.Remove(filepath.Join(member.dir, "000003_fail.up.sql")); err != nil {
		t.Fatal(err)
	}
	if _, err := member.run(MigrationOptions{LockTimeout: 100 * time.Millisecond}); err != nil {
		t.Fatalf("ser-member while ser-order holds its lock: %v", err)
	}

	if _, err := Migrate(ctx, order.target, MigrationOptions{Dir: order.dir}); err == nil || !strings.Contains(err.Error(), "name of the service") {
		t.Fatalf("no service name: %v", err)
	}
}

// Two services that migrate an empty database at the same moment both create
// the record tables; neither may fail on the other's.
func TestMigrateServicesStartTogether(t *testing.T) {
	f := newMigrationFixture(t)
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := 0; i < 6; i++ {
		g := f.as(fmt.Sprintf("ser-%d", i))
		g.file("000001_init.up.sql", fmt.Sprintf("CREATE TABLE IF NOT EXISTS t%d (id BIGINT PRIMARY KEY);", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := g.run(MigrationOptions{})
			// Whoever comes after the first table exists is asked for a
			// baseline; that is the answer to give, not a failed CREATE TABLE.
			if errors.Is(err, ErrBaselineRequired) {
				zero := int64(0)
				if _, err = g.run(MigrationOptions{Baseline: &zero}); err == nil {
					_, err = g.run(MigrationOptions{})
				}
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := f.count("SELECT COUNT(*) FROM schema_migrations WHERE version = 1 AND dirty = 0"); n != 6 {
		t.Fatalf("%d services at version 1, want 6", n)
	}
}

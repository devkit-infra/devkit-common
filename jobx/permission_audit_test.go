package jobx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

type auditFixture struct {
	admin, service *sql.DB
	own, other     string
	user           string
}

func newAuditFixture(t *testing.T) *auditFixture {
	t.Helper()
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	fail := func(format string, args ...any) {
		t.Helper()
		if os.Getenv("TESTX_REQUIRE_MYSQL") == "1" {
			t.Fatalf(format, args...)
		}
		t.Skipf(format, args...)
	}
	if root == "" {
		fail("MYSQL_TEST_DSN_ROOT not set")
	}
	cfg, err := driver.ParseDSN(root)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	deadline := time.Now().Add(60 * time.Second)
	for {
		err = admin.Ping()
		if err == nil || time.Now().After(deadline) || os.Getenv("TESTX_REQUIRE_MYSQL") != "1" {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		fail("MySQL: %v", err)
	}
	suffix := fmt.Sprintf("%d_%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	f := &auditFixture{admin: admin, own: "audit_own_" + suffix, other: "audit_other_" + suffix}
	f.user = fmt.Sprintf("audit_%d", time.Now().UnixNano()%1_000_000_000_000)
	t.Cleanup(func() {
		if f.service != nil {
			f.service.Close()
		}
		admin.Exec("DROP DATABASE IF EXISTS `" + f.own + "`")
		admin.Exec("DROP DATABASE IF EXISTS `" + f.other + "`")
		admin.Exec("DROP USER IF EXISTS '" + f.user + "'@'%'")
	})
	f.exec(t, "CREATE DATABASE `"+f.own+"`")
	f.exec(t, "CREATE DATABASE `"+f.other+"`")
	f.exec(t, "CREATE TABLE `"+f.own+"`.items (id INT, secret INT)")
	f.exec(t, "CREATE TABLE `"+f.other+"`.items (id INT, secret INT)")
	f.exec(t, "CREATE USER '"+f.user+"'@'%' IDENTIFIED BY 'audit-test'")
	f.exec(t, "GRANT SELECT ON `"+f.own+"`.* TO '"+f.user+"'@'%'")
	sc := cfg.Clone()
	sc.User = f.user
	sc.Passwd = "audit-test"
	sc.DBName = f.own
	f.service, err = sql.Open("mysql", sc.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *auditFixture) exec(t *testing.T, q string) {
	t.Helper()
	if _, err := f.admin.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func (f *auditFixture) audit(targets ...DatabaseTable) PermissionAudit {
	return PermissionAudit{
		DB:      func(context.Context) (*sql.DB, error) { return f.service, nil },
		Targets: targets,
	}
}

func TestPermissionAuditMySQL(t *testing.T) {
	f := newAuditFixture(t)
	ctx := context.Background()
	target := DatabaseTable{Database: f.other, Table: "items"}

	calls := 0
	a := f.audit(target)
	a.DB = func(context.Context) (*sql.DB, error) { calls++; return f.service, nil }
	job := a.Job()
	if calls != 0 {
		t.Fatal("registering the job opened the database")
	}
	if err := Execute(ctx, "audit-test", []Job{job}, job.Name, nil); err != nil {
		t.Fatalf("denied access must pass: %v", err)
	}

	alerts := 0
	var alertErr error
	failing := func(name string, a PermissionAudit, want string) {
		t.Helper()
		before := alerts
		a.Alert = func(_ context.Context, err error) error {
			alerts++
			alertErr = err
			return nil
		}
		err := a.Run(ctx)
		if !errors.Is(err, ErrPermissionAudit) || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: got %v, want %q", name, err, want)
		}
		if alerts != before+1 || !errors.Is(alertErr, ErrPermissionAudit) {
			t.Fatalf("%s: alert not called", name)
		}
	}

	// The service's own database is not another database.
	failing("own database", f.audit(DatabaseTable{Database: f.own, Table: "items"}), "own database")

	// A column-level grant already exposes data.
	f.exec(t, "GRANT SELECT (id) ON `"+f.other+"`.items TO '"+f.user+"'@'%'")
	failing("column grant", f.audit(target), "is readable")

	f.exec(t, "GRANT SELECT ON `"+f.other+"`.* TO '"+f.user+"'@'%'")
	failing("empty readable table", f.audit(target), "is readable")
	f.exec(t, "INSERT INTO `"+f.other+"`.items VALUES (1, 2)")
	failing("readable table", f.audit(target), "is readable")
	failing("missing table", f.audit(DatabaseTable{Database: f.other, Table: "missing"}), "1146")

	adminAudit := PermissionAudit{
		DB:      func(context.Context) (*sql.DB, error) { return f.admin, nil },
		Targets: []DatabaseTable{target},
	}
	// The root connection has no default database.
	failing("no default database", adminAudit, "no current database")

	f.exec(t, "REVOKE SELECT ON `"+f.other+"`.* FROM '"+f.user+"'@'%'")
	f.exec(t, "REVOKE SELECT (id) ON `"+f.other+"`.items FROM '"+f.user+"'@'%'")
	if err := f.audit(target).Run(ctx); err != nil {
		t.Fatalf("revoked access must pass again: %v", err)
	}

	f.service.Close()
	failing("closed database", f.audit(target), "connect")
}

func TestPermissionAuditConfiguration(t *testing.T) {
	ctx := context.Background()
	target := []DatabaseTable{{Database: "other", Table: "items"}}
	nilDB := func(context.Context) (*sql.DB, error) { return nil, nil }
	for name, a := range map[string]PermissionAudit{
		"no callback":  {Targets: target},
		"no targets":   {DB: nilDB},
		"nil database": {DB: nilDB, Targets: target},
		"injection":    {DB: nilDB, Targets: []DatabaseTable{{Database: "other`; DROP TABLE x; --", Table: "items"}}},
		"empty table":  {DB: nilDB, Targets: []DatabaseTable{{Database: "other"}}},
		"callback error": {DB: func(context.Context) (*sql.DB, error) {
			return nil, errors.New("unavailable")
		}, Targets: target},
	} {
		t.Run(name, func(t *testing.T) {
			if err := a.Run(ctx); !errors.Is(err, ErrPermissionAudit) {
				t.Fatalf("got %v", err)
			}
		})
	}

	// A port with nothing listening: a network error is not a denial.
	db, err := sql.Open("mysql", "u:p@tcp(127.0.0.1:1)/own?timeout=1s")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	alertFailure := errors.New("alert unavailable")
	a := PermissionAudit{
		DB:      func(context.Context) (*sql.DB, error) { return db, nil },
		Targets: target,
		Alert:   func(context.Context, error) error { return alertFailure },
	}
	err = a.Run(ctx)
	if !errors.Is(err, ErrPermissionAudit) || !errors.Is(err, alertFailure) {
		t.Fatalf("network error: %v", err)
	}
}

func TestPermissionDeniedCodes(t *testing.T) {
	for _, code := range []uint16{1044, 1142, 1143} {
		if !permissionDenied(fmt.Errorf("wrapped: %w", &driver.MySQLError{Number: code})) {
			t.Errorf("%d must be a denial", code)
		}
	}
	for _, err := range []error{
		nil,
		context.DeadlineExceeded,
		errors.New("Error 1142: SELECT command denied"),
		&driver.MySQLError{Number: 1146},
		&driver.MySQLError{Number: 1049},
		&driver.MySQLError{Number: 1045},
		&driver.MySQLError{Number: 1054},
		&driver.MySQLError{Number: 2006},
	} {
		if permissionDenied(err) {
			t.Errorf("%v must not be a denial", err)
		}
	}
}

package starrocksx

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestPrepare(t *testing.T) {
	c := &Client{tenant: "tenant_a"}
	q, args, err := c.prepare("SELECT uid FROM member WHERE tenant_id = :tenant AND status = ? AND note = ':tenant?' AND created_at > ?", []any{1, "x"})
	if err != nil {
		t.Fatal(err)
	}
	if q != "SELECT uid FROM member WHERE tenant_id = ? AND status = ? AND note = ':tenant?' AND created_at > ?" {
		t.Fatalf("%q", q)
	}
	if len(args) != 3 || args[0] != "tenant_a" || args[1] != 1 || args[2] != "x" {
		t.Fatalf("%v", args)
	}
	// :tenant may appear twice, anywhere
	q, args, _ = c.prepare("WITH a AS (SELECT 1 FROM t WHERE tenant_id = :tenant) SELECT * FROM a, b WHERE b.tenant_id = :tenant AND b.x = ?", []any{9})
	if len(args) != 3 || args[0] != "tenant_a" || args[1] != "tenant_a" || args[2] != 9 {
		t.Fatalf("%q %v", q, args)
	}
	if _, _, err := c.prepare("SELECT 1 FROM member WHERE status = ?", []any{1}); !errors.Is(err, ErrNoTenant) {
		t.Fatalf("no tenant: %v", err)
	}
	if _, _, err := c.prepare("DELETE FROM member WHERE tenant_id = :tenant", nil); !errors.Is(err, ErrNotReadOnly) {
		t.Fatalf("delete: %v", err)
	}
	if _, _, err := c.prepare("-- comment\n  select 1 where tenant_id = :tenant", nil); err != nil {
		t.Fatalf("comment then select: %v", err)
	}
	if _, _, err := c.prepare("SELECT ? FROM t WHERE tenant_id = :tenant", nil); err == nil {
		t.Fatal("arg count")
	}
	if snake("CreatedAt") != "created_at" || snake("UID") != "uid" || snake("N") != "n" {
		t.Fatal(snake("CreatedAt"), snake("UID"))
	}
}

func TestPrepareScannerGuardsStringsCommentsAndMultiStatements(t *testing.T) {
	c := &Client{tenant: "tenant_a"}

	// :tenant inside string literals, quoted identifiers, or comments does not count.
	noTenant := []string{
		"SELECT COUNT(*) FROM bet WHERE memo = ':tenant'",
		`SELECT COUNT(*) FROM bet WHERE memo = ":tenant"`,
		"SELECT COUNT(*) FROM `:tenant`",
		"SELECT uid, amount FROM bet\n-- WHERE tenant_id = :tenant\n",
		"SELECT uid, amount FROM bet\n# WHERE tenant_id = :tenant\nLIMIT 10",
		"SELECT uid, amount FROM bet /* WHERE tenant_id = :tenant */ LIMIT 10",
		"SELECT uid FROM bet WHERE tenant_id = :tenant_id",
	}
	for _, q := range noTenant {
		if _, _, err := c.prepare(q, nil); !errors.Is(err, ErrNoTenant) {
			t.Errorf("query %q: err = %v, want ErrNoTenant", q, err)
		}
	}

	// Escaped quotes inside string literals (\' and '') must not desync the scanner.
	escaped := []struct {
		in   string
		args []any
		want int
	}{
		{`SELECT uid FROM bet WHERE note = 'it\'s' AND tenant_id = :tenant`, nil, 1},
		{`SELECT uid FROM bet WHERE note = 'it''s' AND tenant_id = :tenant`, nil, 1},
		{`SELECT uid FROM bet WHERE note = "a\"b""c" AND tenant_id = :tenant AND status = ?`, []any{1}, 2},
		{"# leading hash comment\n/* block ? :tenant */ SELECT uid FROM bet WHERE tenant_id = :tenant -- really?", nil, 1},
		{"SELECT uid FROM bet WHERE note = 'semi;colon' AND tenant_id = :tenant; -- trailing comment\n  ", nil, 1},
		{"(SELECT uid FROM a WHERE tenant_id = :tenant) UNION ALL (SELECT uid FROM b WHERE tenant_id = :tenant)", nil, 2},
	}
	for _, tc := range escaped {
		out, args, err := c.prepare(tc.in, tc.args)
		if err != nil {
			t.Errorf("query %q failed: %v", tc.in, err)
			continue
		}
		if len(args) != tc.want || args[0] != "tenant_a" {
			t.Errorf("query %q -> out=%q args=%v, want %d args starting with tenant_a", tc.in, out, args, tc.want)
		}
	}

	// Non-SELECT, CTE writes, multi-statements, INTO OUTFILE, and unclosed literals/comments are refused.
	notReadOnly := []string{
		"SELECT 1 FROM t WHERE tenant_id = :tenant; DROP TABLE t",
		"SELECT 1 FROM t WHERE tenant_id = :tenant; SELECT 2 FROM t WHERE tenant_id = :tenant",
		"WITH x AS (SELECT 1) DELETE FROM bet WHERE tenant_id = :tenant",
		"WITH x AS (SELECT 1), y AS (SELECT 2) UPDATE bet SET amount = 0 WHERE tenant_id = :tenant",
		"SELECT uid FROM bet WHERE tenant_id = :tenant INTO OUTFILE 's3://bucket/x'",
		"SELECT uid FROM bet WHERE tenant_id = :tenant /* unclosed",
		"SELECT uid FROM bet WHERE note = 'unclosed AND tenant_id = :tenant",
	}
	for _, q := range notReadOnly {
		if _, _, err := c.prepare(q, nil); !errors.Is(err, ErrNotReadOnly) {
			t.Errorf("query %q: err = %v, want ErrNotReadOnly", q, err)
		}
	}
}

// TestAgainstMySQL uses a MySQL as the stand-in for StarRocks (same protocol):
// Query scans structs and scalars, QueryRow one row, the row cap applies.
func TestAgainstMySQL(t *testing.T) {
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
	for _, q := range []string{"DROP DATABASE IF EXISTS starrocksx_test", "CREATE DATABASE starrocksx_test",
		"CREATE TABLE starrocksx_test.member (tenant_id VARCHAR(32), uid BIGINT, username VARCHAR(64), status INT, created_at DATETIME(3))",
		"INSERT INTO starrocksx_test.member VALUES ('tenant_a',1,'alice',1,NOW(3)),('tenant_a',2,'bob',0,NOW(3)),('tenant_b',3,'eve',1,NOW(3))"} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS starrocksx_test")
	dsn, _ := gomysql.ParseDSN(root)
	c, err := Open(context.Background(), Target{Addr: dsn.Addr, DB: "starrocksx_test", User: dsn.User, Password: dsn.Passwd}, Config{MaxRows: 2}, "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	var byStatus []struct {
		Status int   `db:"status"`
		N      int64 `db:"n"`
	}
	if err := c.Query(ctx, &byStatus, "SELECT status, COUNT(*) AS n FROM member WHERE tenant_id = :tenant GROUP BY status ORDER BY status"); err != nil {
		t.Fatal(err)
	}
	if len(byStatus) != 2 || byStatus[0].Status != 0 || byStatus[0].N != 1 || byStatus[1].N != 1 {
		t.Fatalf("%+v", byStatus)
	}
	var names []string
	if err := c.Query(ctx, &names, "SELECT username FROM member WHERE tenant_id = :tenant AND status = ? ORDER BY uid", 1); err != nil || len(names) != 1 || names[0] != "alice" {
		t.Fatalf("%v %v", names, err)
	}
	var total int64
	if err := c.QueryRow(ctx, &total, "SELECT COUNT(*) FROM member WHERE tenant_id = :tenant"); err != nil || total != 2 {
		t.Fatalf("total=%d %v (tenant_b must not count)", total, err)
	}
	var one struct {
		UID      int64
		Username string
	}
	if err := c.QueryRow(ctx, &one, "SELECT uid, username FROM member WHERE tenant_id = :tenant AND uid = ?", 2); err != nil || one.Username != "bob" {
		t.Fatalf("%+v %v", one, err)
	}
	if err := c.QueryRow(ctx, &one, "SELECT uid, username FROM member WHERE tenant_id = :tenant AND uid = ?", 99); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("no row: %v", err)
	}
	var all []struct{ UID int64 }
	admin.Exec("INSERT INTO starrocksx_test.member VALUES ('tenant_a',4,'carl',1,NOW(3))")
	if err := c.Query(ctx, &all, "SELECT uid FROM member WHERE tenant_id = :tenant"); !errors.Is(err, ErrTooManyRows) {
		t.Fatalf("row cap: %v", err)
	}
	var bad []struct{ Nope int }
	if err := c.Query(ctx, &bad, "SELECT uid FROM member WHERE tenant_id = :tenant"); err == nil {
		t.Fatal("unmapped column accepted")
	}
	// Escaped quotes and comments with ? work end-to-end with InterpolateParams against MySQL.
	var cnt int64
	if err := c.QueryRow(ctx, &cnt, `SELECT COUNT(*) FROM member WHERE username != 'it\'s' AND tenant_id = :tenant AND status = ? -- really?`, 1); err != nil || cnt != 2 {
		t.Fatalf("escaped quote + comment ?: cnt=%d err=%v", cnt, err)
	}
}

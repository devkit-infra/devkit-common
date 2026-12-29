package mysqlx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/devkit-infra/devkit-common/config"
)

func TestReadReplicaConfig(t *testing.T) {
	base := Config{Enabled: true, DB: "shop", User: "shop"}
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, addr := range []string{"replica", "replica:", ":3306", "replica:0", "replica:70000", "replica)/x:3306"} {
		c := base
		c.ReadAddr = addr
		if c.Validate() == nil {
			t.Errorf("read_addr %q accepted", addr)
		}
	}
	c := base
	c.ReadAddr = "[::1]:3306"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.ReadMaxOpen = -1
	if c.Validate() == nil {
		t.Error("negative read_max_open accepted")
	}
	if _, err := OpenRead(context.Background(), Target{}, base); err == nil {
		t.Error("OpenRead without read_addr succeeded")
	}
}

func TestReadReplicaIsReadOnly(t *testing.T) {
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
	defer admin.Close()
	name := fmt.Sprintf("replica_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE `" + name + "`"); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec("DROP DATABASE IF EXISTS `" + name + "`")

	ctx := context.Background()
	target := Target{Addr: dsn.Addr, DB: name, User: dsn.User, Password: dsn.Passwd,
		Params: "transaction_read_only=0&multiStatements=true"}
	cfg := Config{Enabled: true, MaxOpen: 7, MaxIdle: 3, ReadAddr: dsn.Addr,
		ReadMaxOpen: 3, ReadMaxIdle: 2, ReadConnMaxLifetime: config.Duration(time.Minute)}
	primary, err := Open(ctx, Target{Addr: dsn.Addr, DB: name, User: dsn.User, Password: dsn.Passwd}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer Close(primary)
	type item struct {
		ID int64 `gorm:"primaryKey"`
	}
	if err := primary.Exec("CREATE TABLE items (id BIGINT PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}
	if err := primary.Create(&item{ID: 1}).Error; err != nil {
		t.Fatal(err)
	}

	read, err := OpenRead(ctx, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer Close(read)
	rs, _ := read.DB()
	ps, _ := primary.DB()
	if rs == ps {
		t.Fatal("replica shares the primary pool")
	}
	if rs.Stats().MaxOpenConnections != 3 || ps.Stats().MaxOpenConnections != 7 {
		t.Fatalf("pool sizes: read %d, primary %d", rs.Stats().MaxOpenConnections, ps.Stats().MaxOpenConnections)
	}

	var got []item
	if err := read.Find(&got).Error; err != nil || len(got) != 1 {
		t.Fatalf("read: %v %v", got, err)
	}
	var n int
	if err := read.Raw("/* report */ SELECT COUNT(*) FROM items").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("raw read: %d %v", n, err)
	}

	if err := read.Create(&item{ID: 2}).Error; !errors.Is(err, ErrReadOnly) {
		t.Errorf("create: %v", err)
	}
	if err := read.Model(&item{}).Where("id = 1").Update("id", 3).Error; !errors.Is(err, ErrReadOnly) {
		t.Errorf("update: %v", err)
	}
	if err := read.Delete(&item{ID: 1}).Error; !errors.Is(err, ErrReadOnly) {
		t.Errorf("delete: %v", err)
	}
	for _, q := range []string{
		"INSERT INTO items VALUES (4)",
		"DROP TABLE items",
		"SET SESSION transaction_read_only = 0",
		"/*!40101 SET SESSION transaction_read_only = 0 */",
	} {
		if err := read.Exec(q).Error; !errors.Is(err, ErrReadOnly) {
			t.Errorf("%s: %v", q, err)
		}
	}

	// The server itself refuses writes on every pooled connection, including
	// connections opened later.
	var wg sync.WaitGroup
	conns := make([]*sql.Conn, 3)
	for i := range conns {
		c, err := rs.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = c
	}
	for i, c := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer c.Close()
			if _, err := c.ExecContext(ctx, "INSERT INTO items VALUES (?)", 10+i); !IsCode(err, 1792) {
				t.Errorf("direct write on connection %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	rs.SetMaxIdleConns(0)
	if _, err := rs.ExecContext(ctx, "INSERT INTO items VALUES (20)"); !IsCode(err, 1792) {
		t.Errorf("direct write on a new connection: %v", err)
	}
	if err := primary.Raw("SELECT COUNT(*) FROM items").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("primary rows: %d %v", n, err)
	}
}

// The guard judges the statement, not its first word: `WITH ... DELETE` begins
// with a reading keyword, and a comment the server executes can hold a write
// in front of a SELECT.
func TestReadStatementAllowed(t *testing.T) {
	for _, q := range []string{
		"SELECT 1",
		"  select id from items where name = 'a;b' -- trailing\n",
		"/* report */ SELECT COUNT(*) FROM items;",
		"# note\nSELECT 1",
		"SELECT /*+ MAX_EXECUTION_TIME(1000) */ id FROM items",
		"SELECT REPLACE(name, 'a', 'b') FROM items FOR UPDATE",
		"SELECT 1 --1",
		"(SELECT 1) UNION (SELECT 2)",
		"WITH old AS (SELECT id FROM items) SELECT * FROM old",
		"WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3), `m` AS (SELECT 2) SELECT * FROM n, m",
		"WITH a AS (SELECT 1) (SELECT * FROM a)",
		"WITH a AS (SELECT 1) TABLE a",
		"SHOW TABLES",
		"DESCRIBE items",
		"EXPLAIN ANALYZE SELECT * FROM items",
		"EXPLAIN DELETE FROM items",
		"TABLE items",
		"VALUES ROW(1, 2)",
	} {
		if !readStatementAllowed(q) {
			t.Errorf("refused a read: %s", q)
		}
	}
	for _, q := range []string{
		"",
		"INSERT INTO items VALUES (4)",
		"WITH old AS (SELECT id FROM items) DELETE FROM items WHERE id IN (SELECT id FROM old)",
		"with old as (select 1), other (a) as (select 2) update items set id = 2",
		"WITH old AS (SELECT 1) INSERT INTO items SELECT * FROM old",
		"WITH old AS (SELECT 1)",
		"/*!80000 INSERT INTO items VALUES (4) */ SELECT 1",
		"SELECT 1 /*!80000 INTO OUTFILE '/tmp/x' */",
		"/*M!100000 DELETE FROM items */ SELECT 1",
		"SELECT 1; DELETE FROM items",
		"SELECT 1 --1; DELETE FROM items",
		"SELECT 'a\\'; DELETE FROM items",
		"SELECT 1 /* unclosed",
		"SELECT (1",
		"SELECT 1)",
		"SET SESSION transaction_read_only = 0",
		"CALL cleanup()",
	} {
		if readStatementAllowed(q) {
			t.Errorf("allowed: %s", q)
		}
	}
}

// Without a replica rt.ReadDB shares the primary's pool, where nothing but the
// guard stands between a statement and the data: a write that passed here
// worked on a laptop and in dev and failed where there is a replica.
func TestWrapReadOnlyRefusesWritesBehindAReadingKeyword(t *testing.T) {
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
	defer admin.Close()
	name := fmt.Sprintf("readonly_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE `" + name + "`"); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec("DROP DATABASE IF EXISTS `" + name + "`")

	primary, err := Open(context.Background(), Target{Addr: dsn.Addr, DB: name, User: dsn.User, Password: dsn.Passwd}, Config{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer Close(primary)
	if err := primary.Exec("CREATE TABLE items (id BIGINT PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}
	if err := primary.Exec("INSERT INTO items VALUES (1), (2)").Error; err != nil {
		t.Fatal(err)
	}
	read, err := WrapReadOnly(primary)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"WITH old AS (SELECT id FROM items WHERE id < 2) DELETE FROM items WHERE id IN (SELECT id FROM old)",
		"/*!80000 INSERT INTO items VALUES (9) */ SELECT 1",
	} {
		if err := read.Exec(q).Error; !errors.Is(err, ErrReadOnly) {
			t.Errorf("%s: %v", q, err)
		}
	}
	var ids []int64
	if err := read.Raw("WITH kept AS (SELECT id FROM items) SELECT id FROM kept ORDER BY id").Scan(&ids).Error; err != nil {
		t.Fatalf("a read behind WITH: %v", err)
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Errorf("rows after the refused writes: %v, want [1 2]", ids)
	}
}

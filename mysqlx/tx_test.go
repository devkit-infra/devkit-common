package mysqlx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestRetryDeadlock(t *testing.T) {
	deadlock := fmt.Errorf("repo: save: %w", &gomysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"})
	timeout := &gomysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
	business := errors.New("not enough balance")
	for _, c := range []struct {
		name string
		errs []error // what each run returns
		runs int
		want error
	}{
		{"works at once", []error{nil}, 1, nil},
		{"a deadlock, then works", []error{deadlock, nil}, 2, nil},
		{"works on the last run", []error{deadlock, deadlock, nil}, 3, nil},
		{"gives up after three", []error{deadlock, deadlock, deadlock, nil}, 3, deadlock},
		{"a business error is final", []error{business, nil}, 1, business},
		{"a lock wait timeout is final", []error{timeout, nil}, 1, timeout},
		{"a business error after a deadlock is final", []error{deadlock, business, nil}, 2, business},
	} {
		t.Run(c.name, func(t *testing.T) {
			logs := zlogtest.Capture(t)
			runs := 0
			err := retryDeadlock(context.Background(), func() error { runs++; return c.errs[runs-1] })
			if runs != c.runs || !errors.Is(err, c.want) || (c.want == nil) != (err == nil) {
				t.Fatalf("runs=%d err=%v, want runs=%d err=%v", runs, err, c.runs, c.want)
			}
			// one WARN per rerun, so that a transaction that deadlocks all the time is seen
			reruns := 0
			for _, e := range c.errs[:c.runs-1] {
				if e == deadlock {
					reruns++
				}
			}
			if got := len(logs.Records()); got != reruns {
				t.Errorf("%d records, want %d: %s", got, reruns, logs)
			}
		})
	}
}

func TestRetryDeadlockStopsWithTheContext(t *testing.T) {
	zlogtest.Discard(t)
	ctx, cancel := context.WithCancel(context.Background())
	runs := 0
	err := retryDeadlock(ctx, func() error { runs++; cancel(); return &gomysql.MySQLError{Number: 1213} })
	if runs != 1 || !IsCode(err, 1213) {
		t.Fatalf("a request that is gone must not be run again: runs=%d err=%v", runs, err)
	}
}

// testTx runs against a real server: two transactions that lock the same two
// rows in opposite order.
func testTx(t *testing.T, rootDSN string) {
	zlogtest.Discard(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	root, err := gomysql.ParseDSN(rootDSN)
	if err != nil {
		t.Fatalf("MYSQL_TEST_DSN_ROOT: %v", err)
	}
	admin, err := sql.Open("mysql", rootDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	for _, s := range []string{
		"DROP DATABASE IF EXISTS mysqlx_tx", "CREATE DATABASE mysqlx_tx",
		"CREATE TABLE mysqlx_tx.acct (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)",
	} {
		if _, err := admin.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS mysqlx_tx")
	db, err := Open(ctx, Target{Addr: root.Addr, DB: "mysqlx_tx", User: root.User, Password: root.Passwd}, Config{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer Close(db)

	add := func(tx *gorm.DB, id int) error { return tx.Exec("UPDATE acct SET n = n + 1 WHERE id = ?", id).Error }
	// cross runs two transactions that each lock one row, wait until the other
	// has locked its row, and then want the other's: a certain deadlock on the
	// first run. A rerun finds the gate open.
	cross := func(run func(fn func(tx *gorm.DB) error) error) (errs [2]error, runs [2]int) {
		if err := db.Exec("REPLACE INTO acct VALUES (1, 0), (2, 0)").Error; err != nil {
			t.Fatal(err)
		}
		var gate, done sync.WaitGroup
		gate.Add(2)
		for i := range 2 {
			done.Go(func() {
				errs[i] = run(func(tx *gorm.DB) error {
					runs[i]++
					if err := add(tx, 1+i); err != nil {
						return err
					}
					if runs[i] == 1 {
						gate.Done()
						gate.Wait()
					}
					return add(tx, 2-i)
				})
			})
		}
		done.Wait()
		return errs, runs
	}
	sum := func() (n int64) {
		if err := db.Raw("SELECT SUM(n) FROM acct").Scan(&n).Error; err != nil {
			t.Fatal(err)
		}
		return n
	}

	// db.Transaction alone: one of the two fails. If this stops being so, the
	// cases below prove nothing.
	errs, _ := cross(func(fn func(tx *gorm.DB) error) error { return db.WithContext(ctx).Transaction(fn) })
	if IsCode(errs[0], 1213) == IsCode(errs[1], 1213) || sum() != 2 {
		t.Fatalf("the test no longer deadlocks: %v, sum %d", errs, sum())
	}

	errs, runs := cross(func(fn func(tx *gorm.DB) error) error { return Tx(ctx, db, fn) })
	if errs[0] != nil || errs[1] != nil || runs[0]+runs[1] != 3 {
		t.Fatalf("Tx: errors %v, runs %v; want no error and one rerun", errs, runs)
	}
	if got := sum(); got != 4 {
		t.Fatalf("each transaction must count exactly once: sum %d, want 4", got)
	}

	// Inside a transaction the inner Tx must not run again by itself: what the
	// outer one wrote before it is gone. The outer Tx runs both again.
	var inner, outer [2]int
	if err := db.Exec("REPLACE INTO acct VALUES (3, 0)").Error; err != nil {
		t.Fatal(err)
	}
	slot := make(chan int, 2)
	slot <- 0
	slot <- 1
	errs, _ = cross(func(fn func(tx *gorm.DB) error) error {
		i := <-slot
		return Tx(ctx, db, func(tx *gorm.DB) error {
			outer[i]++
			return Tx(ctx, tx, func(tx *gorm.DB) error { inner[i]++; return fn(tx) })
		})
	})
	if errs[0] != nil || errs[1] != nil || inner != outer || outer[0]+outer[1] != 3 {
		t.Fatalf("nested: errors %v, inner runs %v, outer runs %v; want the outer one to rerun with the inner one", errs, inner, outer)
	}
	if got := sum(); got != 4 {
		t.Fatalf("nested: sum %d, want 4", got)
	}

	// Any other error rolls back and comes out as it is.
	boom := errors.New("boom")
	if err := Tx(ctx, db, func(tx *gorm.DB) error { _ = add(tx, 1); return boom }); err != boom || sum() != 4 {
		t.Fatalf("a business error: %v, sum %d", err, sum())
	}
}

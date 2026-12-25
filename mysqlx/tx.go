package mysqlx

import (
	"context"
	"math/rand/v2"
	"time"

	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/zlog"
)

const (
	codeDeadlock = 1213

	// txAttempts is the most times Tx runs a transaction: the first run and
	// two more after a deadlock.
	txAttempts = 3
)

// Tx runs fn in one transaction, like db.Transaction, and runs the whole of it
// again when MySQL rolled it back as the victim of a deadlock (1213), three
// times at most. Two transactions that lock the same rows or gaps in a
// different order deadlock now and then however carefully they are written;
// MySQL ends one of them and leaves nothing of it behind, so running it again
// is safe and is what its manual says to do.
//
//	err := mysqlx.Tx(ctx, r.db, func(tx *gorm.DB) error {
//		if err := tx.Create(&order).Error; err != nil {
//			return err
//		}
//		return rt.Kafka.PublishTx(ctx, tx, "events.order", order.No, "order.created", order)
//	})
//
// What fn has to keep to, because it may run more than once:
//
//   - Everything it does goes through tx. An RPC, an HTTP call or a Redis
//     write would happen again on the next run.
//   - It sets the variables it writes to outside itself on every run, it does
//     not append to them.
//   - It returns the error of a failed statement (wrapped with %w is fine). An
//     error turned into a business error, or dropped, hides the deadlock: the
//     transaction is gone by then and is not run again.
//
// Nothing else is retried. A lock wait timeout (1205) already took
// innodb_lock_wait_timeout, 50 seconds by default, and a caller that has
// waited so long is better told than kept waiting. When db is itself a
// transaction (Tx inside Tx, or inside db.Transaction), fn runs once: the
// deadlock ended the outer transaction too, so only the outermost one can run
// everything again.
//
// Tx 在一个事务里跑 fn，和 db.Transaction 一样；事务因死锁被 MySQL 回滚（1213）时整个重跑，最多三次。
// 两个事务以不同的顺序锁同一批行或间隙，写得再小心也偶尔会死锁；MySQL 回滚其中一个，什么都不留下，重跑是
// 安全的，也是 MySQL 手册的建议。
//
// fn 可能不止跑一次，所以：只通过 tx 读写（RPC、HTTP、写 Redis 会再发生一次）；写到外面的变量每次重新赋值，
// 不要追加；语句失败时把原来的 error 返回（用 %w 包一层可以），换成业务错误或者吞掉，就认不出死锁、不会重跑。
// 别的错误都不重跑：等锁超时（1205）已经等了 50 秒。db 本身已经在事务里时只跑一次：死锁连外层事务一起回滚了，
// 只有最外层能从头重来。
func Tx(ctx context.Context, db *gorm.DB, fn func(tx *gorm.DB) error) error {
	db = db.WithContext(ctx)
	run := func() error { return db.Transaction(fn) }
	if _, nested := db.Statement.ConnPool.(gorm.TxCommitter); nested {
		return run()
	}
	return retryDeadlock(ctx, run)
}

// retryDeadlock runs fn until it ends with anything but a deadlock. Between two
// runs it waits a few random milliseconds: the transaction that survived needs
// them to finish. Without the wait a transaction that takes a gap lock and then
// inserts into the gap takes the same lock again at once and deadlocks again;
// with eight of them at the same time some used up all three runs (measured on
// MySQL 8.4).
func retryDeadlock(ctx context.Context, fn func() error) error {
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil || attempt == txAttempts || !IsCode(err, codeDeadlock) {
			return err
		}
		wait := time.Duration(5+rand.IntN(20)) * time.Millisecond * time.Duration(attempt)
		zlog.Ctx(ctx).Warn("transaction rolled back by a deadlock, running it again",
			zlog.Int("attempt", attempt), zlog.Dur("wait", wait))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
	}
}

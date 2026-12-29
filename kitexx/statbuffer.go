package kitexx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/mysqlx"
	"github.com/devkit-infra/devkit-common/redisx"
)

// StatBatchesDDL and StatCountersDDL create the tables of StatBuffer. In uat
// and prod run them with --migrate before enabling a buffer; local and dev
// create them when the buffer is created.
const (
	StatBatchesDDL = `CREATE TABLE IF NOT EXISTS stat_buffer_batches (
  batch_id    CHAR(32)     CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
  buffer_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  KEY idx_stat_buffer_batches_buffer_created (buffer_name, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
	StatCountersDDL = `CREATE TABLE IF NOT EXISTS stat_counters (
  buffer_name VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  stat_key    VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  value       BIGINT       NOT NULL DEFAULT 0,
  updated_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (buffer_name, stat_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
)

// StatBufferOptions configures a statistics buffer of the runtime.
type StatBufferOptions struct {
	redisx.StatBufferOptions
	// BatchRetention is how long idempotency records of acknowledged batches
	// are kept in stat_buffer_batches. Default 30 days. A batch still pending
	// in Redis is never removed. Negative retention disables automatic cleanup.
	BatchRetention time.Duration
	// Write optionally stores a batch in the service's own tables. It runs in
	// the transaction that records the batch id, on the primary database, and
	// must use only tx. It may run more than once after a deadlock. nil writes
	// to stat_counters.
	Write func(ctx context.Context, tx *gorm.DB, batch redisx.StatBatch) error
}

// NewStatBuffer creates and starts a statistics buffer: increments are
// aggregated in Redis and written to the primary MySQL database in batches.
// Call it in app.Setup. On shutdown the buffer flushes after the service's
// cleanup hooks and before Redis and MySQL close.
//
// For statistics only; never use it for financial ledgers or balances.
func (rt *Runtime) NewStatBuffer(opts StatBufferOptions) (*redisx.StatBuffer, error) {
	if rt == nil || rt.DB == nil || rt.Redis == nil {
		return nil, errors.New("kitexx: StatBuffer needs mysql.enabled: true and redis.enabled: true")
	}
	db := rt.DB
	var b *redisx.StatBuffer
	persist := func(ctx context.Context, batch redisx.StatBatch) error {
		return persistStatBatchChecked(ctx, db, batch, opts.Write, b.PendingBatch)
	}
	var err error
	b, err = redisx.NewStatBuffer(rt.Redis, opts.StatBufferOptions, persist)
	if err != nil {
		return nil, err
	}
	if utf8.RuneCountInString(b.Name()) > 191 {
		return nil, fmt.Errorf("kitexx: StatBuffer name %q is too long", b.Name())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := rt.ensureStatTables(ctx, opts.Write == nil); err != nil {
		return nil, err
	}
	// --verify is read-only. A takeover instance leaves flushing to the
	// deployed service, which shares the same Redis buffer. [takeover]
	if VerifyFlag() || rt.InTakeover() {
		hooksMu.Lock()
		hooks = append(hooks, namedHook{stage: StageInfra, name: "stat buffer " + opts.Name + " stop", beforeInfra: true,
			fn: func() error { b.Stop(); return nil }})
		hooksMu.Unlock()
		return b, nil
	}
	retention := opts.BatchRetention
	if retention == 0 {
		retention = DefaultStatBatchRetention
	}
	if retention > 0 {
		err := b.SetCleanup(func(ctx context.Context) (bool, error) {
			_, more, err := cleanupStatBatches(ctx, db, b.Name(), retention, b.PendingBatch)
			return more, err
		})
		if err != nil {
			return nil, err
		}
	}
	name := "stat buffer " + opts.Name + " flush"
	hooksMu.Lock()
	hooks = append(hooks, namedHook{stage: StageInfra, name: name, beforeInfra: true, fn: b.Close,
		fnCtx: b.CloseContext, timeout: b.CloseTimeout})
	hooksMu.Unlock()
	b.Start()
	return b, nil
}

// DefaultStatBatchRetention is how long acknowledged statistics batches are
// kept for idempotency.
const DefaultStatBatchRetention = 30 * 24 * time.Hour

const (
	statCleanupChunk  = 500
	statCleanupChunks = 20
)

// cleanupStatBatches deletes old idempotency records of one buffer in bounded
// chunks. A batch is created in Redis before its record is written to MySQL,
// and its id is never used again. Therefore a record whose batch is not
// pending in Redis has been acknowledged. The records are locked before Redis
// is read; a writer that inserts a deleted record afterwards checks Redis
// again and does not apply the batch.
func cleanupStatBatches(ctx context.Context, db *gorm.DB, buffer string, retention time.Duration,
	pendingBatch func(context.Context) (string, error)) (deleted int64, more bool, err error) {
	if retention <= 0 {
		return 0, false, errors.New("kitexx: stat batch retention must be positive")
	}
	micros := max(retention.Microseconds(), 1)
	excluded := ""
	for chunk := 0; chunk < statCleanupChunks; chunk++ {
		if err := ctx.Err(); err != nil {
			return deleted, false, err
		}
		var candidates []string
		q := db.WithContext(ctx).Table("stat_buffer_batches").
			Where("buffer_name = ? AND created_at < TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(3))", buffer, -micros)
		if excluded != "" {
			q = q.Where("batch_id <> ?", excluded)
		}
		if err := q.Order("created_at").Limit(statCleanupChunk).Pluck("batch_id", &candidates).Error; err != nil {
			return deleted, false, fmt.Errorf("kitexx: stat buffer %s: find old batches: %w", buffer, err)
		}
		if len(candidates) == 0 {
			return deleted, false, nil
		}
		sort.Strings(candidates)
		var n int64
		var kept string
		err := mysqlx.Tx(ctx, db, func(tx *gorm.DB) error {
			n, kept = 0, ""
			var locked []string
			if err := tx.Raw("SELECT batch_id FROM stat_buffer_batches WHERE buffer_name = ? AND batch_id IN ? ORDER BY batch_id FOR UPDATE",
				buffer, candidates).Scan(&locked).Error; err != nil {
				return err
			}
			if len(locked) == 0 {
				return nil
			}
			readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			pending, err := pendingBatch(readCtx)
			if err == nil {
				err = readCtx.Err()
			}
			cancel()
			if err != nil {
				return err // without Redis, keep every record
			}
			remove := make([]string, 0, len(locked))
			for _, id := range locked {
				if id == pending {
					kept = id
					continue
				}
				remove = append(remove, id)
			}
			if len(remove) == 0 {
				return nil
			}
			res := tx.Exec("DELETE FROM stat_buffer_batches WHERE buffer_name = ? AND batch_id IN ?", buffer, remove)
			n = res.RowsAffected
			return res.Error
		})
		if err != nil {
			return deleted, false, fmt.Errorf("kitexx: stat buffer %s: delete old batches: %w", buffer, err)
		}
		deleted += n
		if kept != "" {
			excluded = kept
		}
		if len(candidates) < statCleanupChunk {
			return deleted, false, nil
		}
	}
	return deleted, true, nil
}

func (rt *Runtime) ensureStatTables(ctx context.Context, counters bool) error {
	want := []struct{ name, ddl string }{{"stat_buffer_batches", StatBatchesDDL}}
	if counters {
		want = append(want, struct{ name, ddl string }{"stat_counters", StatCountersDDL})
	}
	sqlDB, err := rt.DB.DB()
	if err != nil {
		return fmt.Errorf("kitexx: StatBuffer: %w", err)
	}
	for _, w := range want {
		var engine string
		err := sqlDB.QueryRowContext(ctx,
			"SELECT COALESCE(ENGINE, '') FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
			w.name).Scan(&engine)
		if err != nil && !isNoRows(err) {
			return fmt.Errorf("kitexx: StatBuffer: check %s: %w", w.name, err)
		}
		if isNoRows(err) {
			if VerifyFlag() || !rt.Config.MySQL.AutoMigrateOn() || rt.InTakeover() {
				return fmt.Errorf("kitexx: StatBuffer needs table %s; create it with --migrate (kitexx.StatBatchesDDL, kitexx.StatCountersDDL)", w.name)
			}
			if _, err := sqlDB.ExecContext(ctx, w.ddl); err != nil {
				return fmt.Errorf("kitexx: StatBuffer: create %s: %w", w.name, err)
			}
			engine = "InnoDB"
		}
		if !strings.EqualFold(engine, "InnoDB") {
			return fmt.Errorf("kitexx: StatBuffer needs %s to use InnoDB, it uses %q", w.name, engine)
		}
	}
	return nil
}

func isNoRows(err error) bool { return errors.Is(err, sql.ErrNoRows) }

var errStatBatchApplied = errors.New("stat batch already applied")

var errStatBatchNotPending = errors.New("stat batch is no longer pending")

func persistStatBatch(ctx context.Context, db *gorm.DB, batch redisx.StatBatch,
	write func(context.Context, *gorm.DB, redisx.StatBatch) error) error {
	return persistStatBatchChecked(ctx, db, batch, write, nil)
}

func persistStatBatchChecked(ctx context.Context, db *gorm.DB, batch redisx.StatBatch,
	write func(context.Context, *gorm.DB, redisx.StatBatch) error,
	pendingBatch func(context.Context) (string, error)) error {
	if batch.ID == "" {
		return errors.New("kitexx: stat batch has no id")
	}
	if _, nested := db.Statement.ConnPool.(gorm.TxCommitter); nested {
		return errors.New("kitexx: stat batches need their own transaction")
	}
	err := mysqlx.Tx(ctx, db, func(tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO stat_buffer_batches (batch_id, buffer_name, created_at) VALUES (?, ?, UTC_TIMESTAMP(3))",
			batch.ID, batch.Buffer).Error; err != nil {
			if mysqlx.IsCode(err, 1062) {
				return errStatBatchApplied
			}
			return err
		}
		// The insert holds the lock on this batch id. If the batch was
		// acknowledged and its old record cleaned up, a delayed delivery
		// must not apply it again.
		if pendingBatch != nil {
			pending, err := pendingBatch(ctx)
			if err != nil {
				return err
			}
			if pending != batch.ID {
				return errStatBatchNotPending
			}
		}
		if write != nil {
			return write(ctx, tx, batch)
		}
		keys := make([]string, 0, len(batch.Values))
		for k := range batch.Values {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		const chunk = 500
		for start := 0; start < len(keys); start += chunk {
			end := min(start+chunk, len(keys))
			var q strings.Builder
			q.WriteString("INSERT INTO stat_counters (buffer_name, stat_key, value, updated_at) VALUES ")
			args := make([]any, 0, (end-start)*3)
			for i, k := range keys[start:end] {
				if i > 0 {
					q.WriteString(", ")
				}
				q.WriteString("(?, ?, ?, UTC_TIMESTAMP(3))")
				args = append(args, batch.Buffer, k, batch.Values[k])
			}
			q.WriteString(" AS incoming ON DUPLICATE KEY UPDATE value = stat_counters.value + incoming.value, updated_at = incoming.updated_at")
			if err := tx.Exec(q.String(), args...).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, errStatBatchApplied) || errors.Is(err, errStatBatchNotPending) {
		// Not pending: another delivery persisted and acknowledged it.
		return nil
	}
	return err
}

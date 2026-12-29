package kitexx

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/devkit-infra/devkit-common/redisx"
)

func TestStatBufferCleanupKeepsPendingBatches(t *testing.T) {
	rt := statsRuntime(t)
	ctx := context.Background()
	b, err := rt.NewStatBuffer(StatBufferOptions{StatBufferOptions: redisx.StatBufferOptions{
		Name: "cleanup", FlushInterval: time.Hour,
	}})
	if err != nil {
		t.Fatal(err)
	}
	b.Stop()

	// A batch persisted to MySQL but not acknowledged in Redis.
	lost := true
	var pending redisx.StatBatch
	direct, err := redisx.NewStatBuffer(rt.Redis, redisx.StatBufferOptions{Name: "cleanup"}, func(ctx context.Context, batch redisx.StatBatch) error {
		if err := persistStatBatchChecked(ctx, rt.DB, batch, nil, b.PendingBatch); err != nil {
			return err
		}
		pending = batch
		if lost {
			return errors.New("acknowledgement lost")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := direct.Add(ctx, "x", 4); err != nil {
		t.Fatal(err)
	}
	if err := direct.Flush(ctx); err == nil {
		t.Fatal("expected lost acknowledgement")
	}

	exec := func(q string, args ...any) {
		t.Helper()
		if err := rt.DB.Exec(q, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec("UPDATE stat_buffer_batches SET created_at = UTC_TIMESTAMP(3) - INTERVAL 40 DAY WHERE batch_id = ?", pending.ID)

	// More old rows than one cleanup chunk.
	for start := 0; start < 1100; start += 100 {
		q := "INSERT INTO stat_buffer_batches (batch_id, buffer_name, created_at) VALUES "
		var args []any
		for i := start; i < start+100; i++ {
			if i > start {
				q += ","
			}
			q += "(?, ?, UTC_TIMESTAMP(3) - INTERVAL 31 DAY)"
			args = append(args, fmt.Sprintf("%032x", i+1), b.Name())
		}
		exec(q, args...)
	}
	recent := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	other := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	exec("INSERT INTO stat_buffer_batches (batch_id, buffer_name, created_at) VALUES (?, ?, UTC_TIMESTAMP(3) - INTERVAL 29 DAY)", recent, b.Name())
	exec("INSERT INTO stat_buffer_batches (batch_id, buffer_name, created_at) VALUES (?, 'another-buffer', UTC_TIMESTAMP(3) - INTERVAL 90 DAY)", other)

	exists := func(id string) bool {
		t.Helper()
		var n int64
		if err := rt.DB.Raw("SELECT COUNT(*) FROM stat_buffer_batches WHERE batch_id = ?", id).Scan(&n).Error; err != nil {
			t.Fatal(err)
		}
		return n == 1
	}

	// Redis failure deletes nothing.
	_, _, err = cleanupStatBatches(ctx, rt.DB, b.Name(), DefaultStatBatchRetention, func(context.Context) (string, error) {
		return "", errors.New("redis down")
	})
	if err == nil {
		t.Fatal("cleanup succeeded without Redis")
	}
	if !exists(fmt.Sprintf("%032x", 1)) {
		t.Fatal("cleanup deleted a record without knowing the pending batch")
	}

	deleted, more, err := cleanupStatBatches(ctx, rt.DB, b.Name(), DefaultStatBatchRetention, b.PendingBatch)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1100 || more {
		t.Fatalf("deleted=%d more=%v, want 1100 false", deleted, more)
	}
	if !exists(pending.ID) || !exists(recent) || !exists(other) {
		t.Fatalf("kept records: pending=%v recent=%v other buffer=%v", exists(pending.ID), exists(recent), exists(other))
	}

	// The long-pending batch is retried without being applied twice.
	lost = false
	if err := direct.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if v := statValue(t, rt.DB, b.Name(), "x"); v != 4 {
		t.Fatalf("value = %d, want 4", v)
	}
	deleted, _, err = cleanupStatBatches(ctx, rt.DB, b.Name(), DefaultStatBatchRetention, b.PendingBatch)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 || exists(pending.ID) {
		t.Fatalf("acknowledged old batch: deleted=%d exists=%v", deleted, exists(pending.ID))
	}

	// A delayed delivery of the cleaned batch must not apply it again.
	if err := persistStatBatchChecked(ctx, rt.DB, pending, nil, b.PendingBatch); err != nil {
		t.Fatal(err)
	}
	if v := statValue(t, rt.DB, b.Name(), "x"); v != 4 {
		t.Fatalf("delayed delivery applied the batch again: value = %d", v)
	}
	if exists(pending.ID) {
		t.Fatal("delayed delivery recreated the cleaned record")
	}

	// Custom shorter retention.
	deleted, _, err = cleanupStatBatches(ctx, rt.DB, b.Name(), 24*time.Hour, b.PendingBatch)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 || exists(recent) {
		t.Fatalf("custom retention: deleted=%d", deleted)
	}
}

func TestStatBufferCleanupRunsInBackground(t *testing.T) {
	rt := statsRuntime(t)
	b, err := rt.NewStatBuffer(StatBufferOptions{StatBufferOptions: redisx.StatBufferOptions{Name: "registered"}})
	if err != nil {
		t.Fatal(err)
	}
	// Cleanup is installed before Start; replacing it afterwards is refused.
	if err := b.SetCleanup(func(context.Context) (bool, error) { return false, nil }); err == nil {
		t.Fatal("cleanup could be replaced after Start")
	}
	hooksMu.Lock()
	found := false
	for _, h := range hooks {
		if h.name == "stat buffer registered flush" {
			found = h.fnCtx != nil && h.timeout != nil
		}
	}
	hooksMu.Unlock()
	if !found {
		t.Fatal("shutdown hook does not receive the shutdown budget")
	}
}

func TestStatBufferCleanupBoundsPendingRead(t *testing.T) {
	rt := statsRuntime(t)
	ctx := context.Background()
	if err := rt.ensureStatTables(ctx, false); err != nil {
		t.Fatal(err)
	}
	id := "cccccccccccccccccccccccccccccccc"
	if err := rt.DB.Exec("INSERT INTO stat_buffer_batches (batch_id, buffer_name, created_at) VALUES (?, 'timeout', UTC_TIMESTAMP(3) - INTERVAL 40 DAY)", id).Error; err != nil {
		t.Fatal(err)
	}
	deleted, _, err := cleanupStatBatches(ctx, rt.DB, "timeout", DefaultStatBatchRetention, func(ctx context.Context) (string, error) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 3*time.Second {
			t.Errorf("pending read has no short deadline: %v %v", deadline, ok)
		}
		return "", context.DeadlineExceeded
	})
	if !errors.Is(err, context.DeadlineExceeded) || deleted != 0 {
		t.Fatalf("deleted=%d err=%v", deleted, err)
	}
	var columns []string
	if err := rt.DB.Raw("SELECT COLUMN_NAME FROM information_schema.statistics WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'stat_buffer_batches' AND INDEX_NAME = 'idx_stat_buffer_batches_buffer_created' ORDER BY SEQ_IN_INDEX").Scan(&columns).Error; err != nil {
		t.Fatal(err)
	}
	if len(columns) != 2 || columns[0] != "buffer_name" || columns[1] != "created_at" {
		t.Errorf("cleanup index columns = %v", columns)
	}
}

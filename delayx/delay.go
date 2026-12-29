// Package delayx runs a function once at a chosen time: cancel an order
// that is still unpaid in 15 minutes, close betting at kick-off, retry a
// payout in an hour. A task is a row in the service's `delayed_task`
// table, scheduled in the same transaction as the business change that
// needs it (so an order and its cancellation task exist together or not
// at all), and run by a scheduler in the same process when its time comes.
//
// Delivery is at least once: a crash while a task runs reruns it, so a
// handler must be idempotent (re-check the state before acting: "is the
// order still unpaid?"). A failing handler is retried with backoff
// (1m, 2m, 4m ... capped at 1h) up to max_attempts, then the task is
// marked failed and counted in the metrics; the alert on
// delay_tasks_failed catches it. Replicas share the work (SKIP LOCKED).
// A task can be cancelled by its kind and key while still pending (the
// order was paid: cancel the cancellation), or aborted while running.
//
// A kind whose runs take minutes (an export, a reconciliation) is
// registered with Long(): its tasks run in a small pool of their own
// (delay.long_workers) so they never hold up the short tasks, and with
// Timeout(d) for a limit of its own. Every running task heartbeats its
// row; a row whose heartbeat stopped (the process died) is claimed again.
// A run interrupted by the service stopping goes back to pending at once,
// without counting as an attempt.
//
// delayx 在指定时刻执行一次函数：15 分钟后取消未支付订单、开赛封盘、一小时后重试派彩。
// 任务是本服务 `delayed_task` 表的一行，和需要它的业务变更同事务写入（订单和它的取消任务
// 要么一起存在要么都不存在），由同一进程里的调度器到点执行。至少一次：执行中崩溃会重跑，
// handler 必须幂等（先查状态："订单还没付吗？"）。失败按退避重试（1m、2m、4m…封顶 1h）直到
// max_attempts，然后标记失败并计入指标（告警）。多副本分摊。pending 的任务可按 kind+key 取消，
// 运行中的可按 kind+key 终止（Abort）。
//
// 一次要跑几分钟的 kind（导出、对账）用 Long() 注册：在自己的小池子里跑（delay.long_workers），
// 不挡短任务；Timeout(d) 给它单独的时限。运行中的任务定时给自己的行打心跳，心跳停了的行
// （进程死了）会被重新认领。被服务停机打断的任务立刻放回 pending，不计一次尝试。
package delayx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// Config is the `delay:` section. On by default when the service has
// MySQL; nothing runs until app.Setup registers a handler.
type Config struct {
	Enabled      *bool           `yaml:"enabled"`
	PollInterval config.Duration `yaml:"poll_interval"` // default 1s
	Batch        int             `yaml:"batch"`         // default 50
	MaxAttempts  int             `yaml:"max_attempts"`  // default 5
	Timeout      config.Duration `yaml:"timeout"`       // per run, default 60s; a kind overrides it with Timeout(d)
	Retention    config.Duration `yaml:"retention"`     // done / failed rows kept, default 168h
	LongWorkers  int             `yaml:"long_workers"`  // runs of Long() kinds at once per replica, default 1
	Heartbeat    config.Duration `yaml:"heartbeat"`     // a running task refreshes locked_at this often, default 30s
}

func (c Config) EnabledOrDefault() bool   { return c.Enabled == nil || *c.Enabled }
func (c Config) interval() time.Duration  { return c.PollInterval.Or(time.Second) }
func (c Config) batch() int               { return orInt(c.Batch, 50) }
func (c Config) maxAttempts() int         { return orInt(c.MaxAttempts, 5) }
func (c Config) timeout() time.Duration   { return c.Timeout.Or(60 * time.Second) }
func (c Config) retention() time.Duration { return c.Retention.Or(168 * time.Hour) }
func (c Config) longWorkers() int         { return orInt(c.LongWorkers, 1) }
func (c Config) heartbeat() time.Duration { return c.Heartbeat.Or(30 * time.Second) }

// stale is how long a running row may go without a heartbeat before it
// counts as abandoned (the process died) and is claimed again.
func (c Config) stale() time.Duration { return 3 * c.heartbeat() }

func orInt(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

// Status of a task row.
const (
	StatusPending = "pending"
	StatusRunning = "running"
	StatusDone    = "done"
	StatusFailed  = "failed"
	StatusCancel  = "cancelled"
)

// ErrAborted is the cause of a handler's ctx when Abort was called on its
// task: `context.Cause(ctx) == delayx.ErrAborted`. The row is already
// cancelled; the handler only has to stop and clean up.
var ErrAborted = errors.New("delayx: task aborted")

// ErrShutdown is the cause of a handler's ctx when the service is
// stopping. The task goes back to pending without counting an attempt.
var ErrShutdown = errors.New("delayx: service stopping")

// ErrClaimLost is the cause of a handler's ctx when this process could not
// refresh its heartbeat before stale() elapsed, or another replica already
// took the row over. Unlike ErrAborted, the task itself was not cancelled.
var ErrClaimLost = errors.New("delayx: task claim lost")

// Task is one row of delayed_task.
type Task struct {
	ID        int64      `gorm:"column:id;primaryKey;autoIncrement"`
	TenantID  string     `gorm:"column:tenant_id"`
	Kind      string     `gorm:"column:kind"`
	Key       string     `gorm:"column:task_key"`
	RunAt     time.Time  `gorm:"column:run_at"`
	Payload   []byte     `gorm:"column:payload"`
	Status    string     `gorm:"column:status"`
	Attempts  int        `gorm:"column:attempts"`
	LastError string     `gorm:"column:last_error"`
	LockedAt  *time.Time `gorm:"column:locked_at"`
	CreatedAt time.Time  `gorm:"column:created_at"`
	UpdatedAt time.Time  `gorm:"column:updated_at"`
}

// TableName is "delayed_task".
func (Task) TableName() string { return "delayed_task" }

// DDL is the table; the framework creates it (EnsureFrameworkTables).
const DDL = `CREATE TABLE IF NOT EXISTS delayed_task (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  kind        VARCHAR(64)  NOT NULL COMMENT 'handler 名，如 order.cancel-unpaid',
  task_key    VARCHAR(128) NOT NULL DEFAULT '' COMMENT '业务键，如订单号；kind+key 可取消',
  run_at      DATETIME(3)  NOT NULL COMMENT '到点时间，UTC',
  payload     JSON         NOT NULL,
  status      VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending running done failed cancelled',
  attempts    INT          NOT NULL DEFAULT 0,
  last_error  VARCHAR(512) NOT NULL DEFAULT '',
  locked_at   DATETIME(3)  NULL COMMENT '认领时间，运行中每个心跳刷新',
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  KEY idx_delayed_task_due (status, run_at),
  KEY idx_delayed_task_key (kind, task_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`

// TenantColumn adds the dynamic-tenant column and index to an existing
// delayed_task table.
const TenantColumn = `ALTER TABLE delayed_task
  ADD COLUMN tenant_id VARCHAR(64) NOT NULL DEFAULT '' COMMENT '动态租户 ID' AFTER id,
  ADD KEY idx_delayed_task_tenant (tenant_id, status, run_at)`

// DynamicDDL is the delayed_task table with tenant_id, for services running
// with tenant.dynamic: true.
func DynamicDDL() string {
	return `CREATE TABLE IF NOT EXISTS delayed_task (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  tenant_id   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '动态租户 ID',
  kind        VARCHAR(64)  NOT NULL COMMENT 'handler 名，如 order.cancel-unpaid',
  task_key    VARCHAR(128) NOT NULL DEFAULT '' COMMENT '业务键，如订单号；kind+key 可取消',
  run_at      DATETIME(3)  NOT NULL COMMENT '到点时间，UTC',
  payload     JSON         NOT NULL,
  status      VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending running done failed cancelled',
  attempts    INT          NOT NULL DEFAULT 0,
  last_error  VARCHAR(512) NOT NULL DEFAULT '',
  locked_at   DATETIME(3)  NULL COMMENT '认领时间，运行中每个心跳刷新',
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  KEY idx_delayed_task_due (status, run_at),
  KEY idx_delayed_task_key (kind, task_key),
  KEY idx_delayed_task_tenant (tenant_id, status, run_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`
}

// Handler runs one task; payload is what Schedule stored. Return nil when
// done (also when there was nothing left to do), an error to retry later.
// ctx ends at the kind's timeout, on Abort (cause ErrAborted) and when
// the service stops (cause ErrShutdown).
type Handler func(ctx context.Context, t *Task) error

// Decode reads the payload into v.
func (t *Task) Decode(v any) error { return json.Unmarshal(t.Payload, v) }

// Option configures the handler of a kind (Handle).
type Option func(*spec)

type spec struct {
	h       Handler
	long    bool
	timeout time.Duration
}

// Long marks a kind whose runs take minutes (an export, a reconciliation):
// its tasks run in the long-task pool (delay.long_workers at once per
// replica, default 1) instead of the poller, so the short tasks of the
// service are never held up behind them. Combine with Timeout.
//
// Long 标记一次要跑几分钟的 kind（导出、对账）：在长任务池里跑（每副本同时 delay.long_workers 个，
// 默认 1），不占轮询协程，短任务不会排在它后面。通常和 Timeout 一起用。
func Long() Option { return func(s *spec) { s.long = true } }

// Timeout is the limit of one run of this kind, instead of delay.timeout.
// At the limit ctx ends; what the handler returns decides retry or not.
//
// Timeout 是这个 kind 一次执行的时限，代替 delay.timeout。到时 ctx 结束，重试与否看 handler 返回什么。
func Timeout(d time.Duration) Option { return func(s *spec) { s.timeout = d } }

// Scheduler owns the handlers and the poller of one service.
type Scheduler struct {
	db      *gorm.DB
	cfg     Config
	service string
	mu      sync.RWMutex
	specs   map[string]spec
	nudge   chan struct{}
	stop    context.CancelFunc
	wg      sync.WaitGroup
	longSem chan struct{}

	// running holds the cancel of every task this process is running, so
	// Abort takes effect at once here (other replicas notice at their next
	// heartbeat) and Stop can tell an interrupted run from a failed one.
	runMu   sync.Mutex
	running map[int64]context.CancelCauseFunc
	// inflight counts claimed tasks until their outcome is written, the
	// long ones in their goroutines included: what Running reports.
	inflight atomic.Int32
}

// New makes the scheduler of a service on its database. The runtime does
// it (rt.Delay); Start runs the poller.
func New(db *gorm.DB, cfg Config, service string) *Scheduler {
	return &Scheduler{
		db: db, cfg: cfg, service: service,
		specs:   map[string]spec{},
		nudge:   make(chan struct{}, 1),
		longSem: make(chan struct{}, cfg.longWorkers()),
		running: map[int64]context.CancelCauseFunc{},
	}
}

// Handle registers the function of a kind, with its options (Long,
// Timeout). Register every kind the service schedules, in app.Setup. The
// scheduler claims, counts and cleans up only the kinds registered here:
// the table may be shared by several services of one database, and each
// one's rows are its own. A task of a kind nobody registers stays pending.
func (s *Scheduler) Handle(kind string, h Handler, opts ...Option) {
	sp := spec{h: h}
	for _, o := range opts {
		o(&sp)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.specs[kind] = sp
}

// Schedule stores a task to run at runAt, inside tx (the business
// change's transaction; pass s.DB() when there is none). payload is
// JSON-encoded for the handler.
//
// Schedule 在事务 tx 里登记一个 runAt 时刻执行的任务（没有事务就传 s.DB()）。
func (s *Scheduler) Schedule(ctx context.Context, tx *gorm.DB, kind, key string, runAt time.Time, payload any) (int64, error) {
	if tx == nil {
		return 0, errors.New("delayx: Schedule needs the transaction's *gorm.DB (or s.DB())")
	}
	if kind == "" {
		return 0, errors.New("delayx: kind is required")
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("delayx: encode payload of %s: %w", kind, err)
	}
	t := &Task{Kind: kind, Key: key, RunAt: runAt.UTC(), Payload: b, Status: StatusPending}
	db := tx.WithContext(ctx)
	if tenantx.Enabled() {
		tid := tenantx.Get(ctx)
		if tid == "" {
			return 0, fmt.Errorf("delayx: schedule %s: missing tenant in dynamic tenant mode", kind)
		}
		if err := tenantx.Current().Check(tid); err != nil {
			return 0, fmt.Errorf("delayx: schedule %s: tenant %q: %w", kind, tid, err)
		}
		t.TenantID = tid
	} else {
		db = db.Omit("TenantID")
	}
	if err := db.Create(t).Error; err != nil {
		return 0, fmt.Errorf("delayx: schedule %s: %w", kind, err)
	}
	zlog.Ctx(ctx).Info("task scheduled", zlog.Str("kind", kind), zlog.Str("key", key), zlog.Int("task_id", t.ID), zlog.Str("run_at", runAt.UTC().Format(time.RFC3339)))
	if time.Until(runAt) <= s.cfg.interval() {
		s.poke()
	}
	return t.ID, nil
}

// Cancel marks the pending tasks of kind and key cancelled (inside tx when
// the cancellation belongs to a change). Returns how many it cancelled.
// A task already running is not touched; Abort stops those too.
func (s *Scheduler) Cancel(ctx context.Context, tx *gorm.DB, kind, key string) (int64, error) {
	if tx == nil {
		tx = s.db
	}
	q := tx.WithContext(ctx).Model(&Task{}).Where("kind = ? AND task_key = ? AND status = ?", kind, key, StatusPending)
	if tenantx.Enabled() {
		tid := tenantx.Get(ctx)
		if tid == "" {
			return 0, fmt.Errorf("delayx: cancel %s: missing tenant in dynamic tenant mode", kind)
		}
		q = q.Where("tenant_id = ?", tid)
	}
	res := q.Updates(map[string]any{"status": StatusCancel, "updated_at": time.Now()})
	if res.Error != nil {
		return 0, res.Error
	}
	if res.RowsAffected > 0 {
		zlog.Ctx(ctx).Info("task cancelled", zlog.Str("kind", kind), zlog.Str("key", key), zlog.Int("count", res.RowsAffected))
	}
	return res.RowsAffected, nil
}

// Abort cancels the tasks of kind and key whether pending or running. A
// run in this process gets its ctx ended now (cause ErrAborted); one on
// another replica at its next heartbeat (delay.heartbeat, 30s). The row
// is cancelled either way; what the handler had done stays, so a handler
// that must undo its work checks `context.Cause(ctx) == delayx.ErrAborted`
// before returning. Returns how many rows it cancelled.
//
// Abort 终止 kind+key 的任务，pending 和 running 都算。本进程里正在跑的立刻结束 ctx
// （cause 是 ErrAborted），别的副本上的在它下一个心跳时结束。行一律改为 cancelled。
func (s *Scheduler) Abort(ctx context.Context, tx *gorm.DB, kind, key string) (int64, error) {
	if tx == nil {
		tx = s.db
	}
	var ids []int64
	q := tx.WithContext(ctx).Model(&Task{}).Where("kind = ? AND task_key = ? AND status IN ?", kind, key, []string{StatusPending, StatusRunning})
	if tenantx.Enabled() {
		tid := tenantx.Get(ctx)
		if tid == "" {
			return 0, fmt.Errorf("delayx: abort %s: missing tenant in dynamic tenant mode", kind)
		}
		q = q.Where("tenant_id = ?", tid)
	}
	if err := q.Pluck("id", &ids).Error; err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	now := s.dbNow(ctx, tx)
	res := tx.WithContext(ctx).Model(&Task{}).Where("id IN ? AND status IN ?", ids, []string{StatusPending, StatusRunning}).
		Updates(map[string]any{"status": StatusCancel, "locked_at": nil, "updated_at": now})
	if res.Error != nil {
		return 0, res.Error
	}
	if inCallerTx(tx) {
		for _, id := range ids {
			if s.isRunning(id) {
				go s.cancelWhenCommitted(id)
			}
		}
	} else {
		for _, id := range ids {
			s.cancelLocal(id, ErrAborted)
		}
	}
	zlog.Ctx(ctx).Info("task aborted", zlog.Str("kind", kind), zlog.Str("key", key), zlog.Int("count", res.RowsAffected))
	return res.RowsAffected, nil
}

func inCallerTx(tx *gorm.DB) bool {
	if tx == nil || tx.Statement == nil || tx.Statement.ConnPool == nil {
		return false
	}
	_, ok := tx.Statement.ConnPool.(gorm.TxCommitter)
	return ok
}

// cancelWhenCommitted waits on a separate connection until the caller's
// transaction has committed the cancelled status before ending the local run.
// If the caller rolls back, the row stays running and the task is untouched.
func (s *Scheduler) cancelWhenCommitted(id int64) {
	wait := 5 * time.Millisecond
	deadline := time.Now().Add(2 * time.Minute)
	for s.isRunning(id) && time.Now().Before(deadline) {
		time.Sleep(wait)
		if wait < 100*time.Millisecond {
			wait *= 2
		}
		var status string
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := s.db.WithContext(cctx).Model(&Task{}).Where("id = ?", id).Pluck("status", &status).Error
		cancel()
		if err != nil {
			continue
		}
		switch status {
		case StatusCancel:
			s.cancelLocal(id, ErrAborted)
			return
		case StatusRunning:
			continue
		default:
			return
		}
	}
}

// DB is the handle for a Schedule without a transaction.
func (s *Scheduler) DB() *gorm.DB { return s.db }

// Handlers is how many kinds are registered; the runtime starts the poller
// only when there is at least one.
func (s *Scheduler) Handlers() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.specs)
}

// Running is how many tasks this process is running right now (the long
// ones included). Tests wait for it to reach zero after RunOnce.
func (s *Scheduler) Running() int { return int(s.inflight.Load()) }

// FailedCount is how many tasks used up their attempts, for the
// post-deploy check and the alert.
func (s *Scheduler) FailedCount(ctx context.Context) (int64, error) {
	kinds := s.all()
	if len(kinds) == 0 {
		return 0, nil
	}
	var n int64
	err := s.db.WithContext(ctx).Model(&Task{}).Where("kind IN ? AND status = ?", kinds, StatusFailed).Count(&n).Error
	return n, err
}

func (s *Scheduler) poke() {
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

// Start runs the poller until ctx ends (the runtime starts it right
// before the server). Nothing runs without a registered handler.
func (s *Scheduler) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	s.stop = cancel
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.cfg.interval())
		defer ticker.Stop()
		cleanup := time.NewTicker(time.Hour)
		defer cleanup.Stop()
		var lastObserve time.Time
		_, long := s.kinds()
		zlog.Info("delayed tasks on", zlog.Int("handlers", int64(s.Handlers())), zlog.Int("long_kinds", int64(len(long))), zlog.Int("long_workers", int64(s.cfg.longWorkers())),
			zlog.Dur("poll_interval", s.cfg.interval()), zlog.Dur("heartbeat", s.cfg.heartbeat()), zlog.Int("max_attempts", int64(s.cfg.maxAttempts())))
		for {
			for {
				ran, err := s.RunOnce(ctx)
				if err != nil && ctx.Err() == nil {
					zlog.Error("delayed tasks round", zlog.Err(err))
				}
				if ran < s.cfg.batch() {
					break
				}
			}
			if time.Since(lastObserve) >= observeEvery {
				s.observe(ctx)
				lastObserve = time.Now()
			}
			select {
			case <-ctx.Done():
				return
			case <-s.nudge:
			case <-ticker.C:
			case <-cleanup.C:
				s.cleanup(ctx)
			}
		}
	}()
}

// Stop ends the poller, ends the ctx of every run in progress (cause
// ErrShutdown) and waits for them to return; each interrupted task is put
// back to pending to run again at once, without counting an attempt.
func (s *Scheduler) Stop() {
	// runs in progress first, so that their ctx carries ErrShutdown as the
	// cause; then the poller, whose ctx the runs descend from
	s.runMu.Lock()
	for _, cancel := range s.running {
		cancel(ErrShutdown)
	}
	s.runMu.Unlock()
	if s.stop != nil {
		s.stop()
	}
	s.wg.Wait()
}

// all is every registered kind: the rows this scheduler owns.
func (s *Scheduler) all() []string {
	short, long := s.kinds()
	return append(short, long...)
}

// kinds splits the registered kinds into short and long.
func (s *Scheduler) kinds() (short, long []string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for k, sp := range s.specs {
		if sp.long {
			long = append(long, k)
		} else {
			short = append(short, k)
		}
	}
	return short, long
}

func (s *Scheduler) spec(kind string) (spec, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sp, ok := s.specs[kind]
	return sp, ok
}

// dbNow reads the database's UTC clock truncated to DATETIME(3) millisecond
// precision so claim and stale checks never depend on replica clock skew.
func (s *Scheduler) dbNow(ctx context.Context, db *gorm.DB) time.Time {
	if db != nil {
		var now time.Time
		if err := db.WithContext(ctx).Raw("SELECT UTC_TIMESTAMP(3)").Scan(&now).Error; err == nil && !now.IsZero() {
			return now.UTC().Truncate(time.Millisecond)
		}
	}
	return time.Now().UTC().Truncate(time.Millisecond)
}

// claimDue claims up to limit due or stale-running tasks for kinds in one
// short transaction. A stale running task counts its crashed run as an
// attempt; once it reaches max_attempts it is marked failed immediately so a
// crash-inducing task cannot loop forever.
func (s *Scheduler) claimDue(ctx context.Context, kinds []string, limit int) ([]Task, error) {
	if len(kinds) == 0 || limit <= 0 {
		return nil, nil
	}
	var claimed []Task
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := s.dbNow(ctx, tx)
		var rows []Task
		q := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"})
		if !tenantx.Enabled() {
			q = q.Omit("TenantID")
		}
		if err := q.
			Where("kind IN ? AND ((status = ? AND run_at <= ?) OR (status = ? AND locked_at < ?))",
				kinds, StatusPending, now, StatusRunning, now.Add(-s.cfg.stale())).
			Order("run_at").Limit(limit).Find(&rows).Error; err != nil {
			return err
		}
		for i := range rows {
			r := &rows[i]
			attempts := r.Attempts
			if r.Status == StatusRunning {
				attempts++
				if attempts >= s.cfg.maxAttempts() {
					msg := "abandoned while running (process crashed or lost database)"
					if err := tx.Model(r).Updates(map[string]any{
						"status":     StatusFailed,
						"attempts":   attempts,
						"locked_at":  nil,
						"last_error": msg,
						"updated_at": now,
					}).Error; err != nil {
						return err
					}
					metricsx.DelayTasksRun.WithLabelValues(r.Kind, "failed").Inc()
					zlog.Error("delayed task failed for good after abandoned runs", zlog.Str("kind", r.Kind), zlog.Str("key", r.Key), zlog.Int("task_id", r.ID), zlog.Int("attempts", int64(attempts)))
					continue
				}
			}
			locked := now
			if r.LockedAt != nil && !locked.After(r.LockedAt.UTC().Truncate(time.Millisecond)) {
				locked = r.LockedAt.UTC().Truncate(time.Millisecond).Add(time.Millisecond)
			}
			if err := tx.Model(r).Updates(map[string]any{
				"status":     StatusRunning,
				"attempts":   attempts,
				"locked_at":  locked,
				"updated_at": now,
			}).Error; err != nil {
				return err
			}
			r.Status = StatusRunning
			r.Attempts = attempts
			r.LockedAt = &locked
			claimed = append(claimed, *r)
		}
		return nil
	})
	return claimed, err
}

// RunOnce claims due tasks and runs them: long kinds are handed to the long
// worker pool up to its available room, and short kinds are claimed one at a
// time up to delay.batch so no claimed row ever sits waiting in memory
// without an active heartbeat. Returns how many tasks it claimed.
func (s *Scheduler) RunOnce(ctx context.Context) (int, error) {
	short, long := s.kinds()
	if len(short) == 0 && len(long) == 0 {
		return 0, nil
	}
	total := 0
	if free := cap(s.longSem) - len(s.longSem); len(long) > 0 && free > 0 {
		claimed, err := s.claimDue(ctx, long, free)
		if err != nil {
			return 0, err
		}
		s.inflight.Add(int32(len(claimed)))
		total += len(claimed)
		for i := range claimed {
			t := claimed[i]
			s.longSem <- struct{}{} // room was checked above; the poller is the only sender
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer func() { <-s.longSem }()
				s.run(ctx, &t)
			}()
		}
	}
	if len(short) > 0 {
		limit := s.cfg.batch()
		for ran := 0; ran < limit && ctx.Err() == nil; ran++ {
			claimed, err := s.claimDue(ctx, short, 1)
			if err != nil {
				return total, err
			}
			if len(claimed) == 0 {
				break
			}
			s.inflight.Add(1)
			total++
			s.run(ctx, &claimed[0])
		}
	}
	return total, nil
}

// bookkeeping is the ctx for writing a task's outcome: the run's own ctx
// may be over (timeout, abort, shutdown) and the row still has to be updated.
func bookkeeping(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
}

func (s *Scheduler) run(ctx context.Context, t *Task) {
	defer s.inflight.Add(-1)
	sp, ok := s.spec(t.Kind)
	start := time.Now()
	logger := zlog.With(zlog.Str("kind", t.Kind), zlog.Str("key", t.Key), zlog.Int("task_id", t.ID), zlog.Int("attempt", int64(t.Attempts+1)))
	bctx, bcancel := bookkeeping(ctx)
	defer bcancel()
	var heldMu sync.Mutex
	heldAt := time.Now().UTC().Truncate(time.Millisecond)
	if t.LockedAt != nil {
		heldAt = t.LockedAt.UTC().Truncate(time.Millisecond)
	}
	if !ok {
		// no handler in this build: back to pending for a build that has one
		s.db.WithContext(bctx).Model(t).Where("status = ? AND locked_at = ?", StatusRunning, heldAt).
			Updates(map[string]any{"status": StatusPending, "locked_at": nil, "last_error": "no handler for kind " + t.Kind})
		logger.Error("delayed task has no handler")
		metricsx.DelayTasksRun.WithLabelValues(t.Kind, "no_handler").Inc()
		return
	}
	runCtx := ctx
	if tenantx.Enabled() {
		now := s.dbNow(bctx, s.db)
		failTenant := func(msg string) {
			s.db.WithContext(bctx).Model(t).Where("status = ? AND locked_at = ?", StatusRunning, heldAt).Updates(map[string]any{
				"status":     StatusFailed,
				"attempts":   t.Attempts + 1,
				"last_error": clip(msg),
				"locked_at":  nil,
				"updated_at": now,
			})
			metricsx.DelayTasksRun.WithLabelValues(t.Kind, "failed").Inc()
			logger.Error(msg, zlog.Str("tenant_id", t.TenantID))
		}
		if t.TenantID == "" {
			failTenant("delayx: missing tenant_id in dynamic tenant mode")
			return
		}
		if err := tenantx.Current().Check(t.TenantID); err != nil {
			if errors.Is(err, tenantx.ErrUnavailable) {
				attempts := t.Attempts + 1
				if attempts >= s.cfg.maxAttempts() {
					failTenant("delayx: tenant domains unavailable: " + err.Error())
					return
				}
				next := now.Add(backoff(attempts))
				s.db.WithContext(bctx).Model(t).Where("status = ? AND locked_at = ?", StatusRunning, heldAt).Updates(map[string]any{
					"status":     StatusPending,
					"attempts":   attempts,
					"last_error": clip(err.Error()),
					"locked_at":  nil,
					"run_at":     next,
					"updated_at": now,
				})
				metricsx.DelayTasksRun.WithLabelValues(t.Kind, "retry").Inc()
				logger.Warn("delayed task deferred: tenant domains unavailable", zlog.Str("tenant_id", t.TenantID), zlog.Str("next", next.UTC().Format(time.RFC3339)))
				return
			}
			failTenant(fmt.Sprintf("delayx: tenant %q is unknown or disabled", t.TenantID))
			return
		}
		runCtx = tenantx.With(tenantx.Clear(runCtx), t.TenantID)
		logger = logger.With(zlog.Str("tenant_id", t.TenantID))
	}
	timeout := sp.timeout
	if timeout <= 0 {
		timeout = s.cfg.timeout()
	}
	rctx, cancel := context.WithCancelCause(runCtx)
	rctx, tcancel := context.WithTimeout(rctx, timeout)
	s.track(t.ID, cancel)
	stopBeat := s.heartbeat(rctx, t, &heldMu, &heldAt, cancel)
	err := safely(rctx, sp.h, t)
	cause := context.Cause(rctx) // before our own cancels overwrite it
	stopBeat()
	tcancel()
	s.untrack(t.ID)
	cancel(nil)

	heldMu.Lock()
	finalHeld := heldAt
	heldMu.Unlock()
	now := s.dbNow(bctx, s.db)

	outcome := func(result string, fields map[string]any) int64 {
		fields["updated_at"] = now
		res := s.db.WithContext(bctx).Model(t).Where("status = ? AND locked_at = ?", StatusRunning, finalHeld).Updates(fields)
		if res.Error != nil {
			logger.Error("delayed task: write outcome", zlog.Str("result", result), zlog.Err(res.Error))
		}
		metricsx.DelayTasksRun.WithLabelValues(t.Kind, result).Inc()
		return res.RowsAffected
	}
	switch {
	case errors.Is(cause, ErrAborted):
		// Abort already made the row cancelled; the guard above means a
		// row that is somehow still running with our claim is finished as cancelled too
		outcome("aborted", map[string]any{"status": StatusCancel, "locked_at": nil, "last_error": clip(ErrAborted.Error())})
		logger.Info("delayed task aborted", zlog.Dur("took", time.Since(start)))
	case errors.Is(cause, ErrClaimLost):
		metricsx.DelayTasksRun.WithLabelValues(t.Kind, "lost_claim").Inc()
		logger.Warn("delayed task lost its claim while running; leaving the row to the new holder", zlog.Dur("took", time.Since(start)))
	case err != nil && (errors.Is(cause, ErrShutdown) || ctx.Err() != nil):
		// interrupted by the service stopping: run again at once, no attempt counted
		outcome("requeued", map[string]any{"status": StatusPending, "locked_at": nil, "run_at": now, "last_error": clip(ErrShutdown.Error())})
		logger.Info("delayed task interrupted by shutdown, back to pending", zlog.Dur("took", time.Since(start)))
	case err == nil:
		if n := outcome("ok", map[string]any{"status": StatusDone, "attempts": t.Attempts + 1, "last_error": "", "locked_at": nil}); n == 0 {
			logger.Warn("delayed task finished but its row was no longer ours (aborted or reclaimed)")
		}
		logger.Info("delayed task done", zlog.Dur("took", time.Since(start)), zlog.Dur("late", start.Sub(t.RunAt)))
	default:
		attempts := t.Attempts + 1
		if attempts >= s.cfg.maxAttempts() {
			outcome("failed", map[string]any{"status": StatusFailed, "attempts": attempts, "last_error": clip(err.Error()), "locked_at": nil})
			logger.Error("delayed task failed for good", zlog.Int("attempts", int64(attempts)), zlog.Err(err))
			return
		}
		next := now.Add(backoff(attempts))
		outcome("retry", map[string]any{"status": StatusPending, "attempts": attempts, "last_error": clip(err.Error()), "locked_at": nil, "run_at": next})
		logger.Warn("delayed task failed, will retry", zlog.Str("next", next.UTC().Format(time.RFC3339)), zlog.Err(err))
	}
}

func (s *Scheduler) track(id int64, cancel context.CancelCauseFunc) {
	s.runMu.Lock()
	s.running[id] = cancel
	s.runMu.Unlock()
}

func (s *Scheduler) untrack(id int64) {
	s.runMu.Lock()
	delete(s.running, id)
	s.runMu.Unlock()
}

func (s *Scheduler) isRunning(id int64) bool {
	s.runMu.Lock()
	_, ok := s.running[id]
	s.runMu.Unlock()
	return ok
}

func (s *Scheduler) cancelLocal(id int64, cause error) {
	s.runMu.Lock()
	cancel := s.running[id]
	s.runMu.Unlock()
	if cancel != nil {
		cancel(cause)
	}
}

// heartbeat refreshes locked_at of a running task every delay.heartbeat so
// that no replica takes it for abandoned. A row cancelled by Abort ends the
// run with cause ErrAborted; a row reclaimed by another replica, or a
// database unreachable for almost stale(), ends the run with cause ErrClaimLost.
func (s *Scheduler) heartbeat(ctx context.Context, t *Task, heldMu *sync.Mutex, heldAt *time.Time, cancel context.CancelCauseFunc) (stop func()) {
	done := make(chan struct{})
	exit := make(chan struct{})
	var once sync.Once
	sureWindow := s.cfg.stale() - s.cfg.heartbeat()/3
	if sureWindow <= 0 {
		sureWindow = s.cfg.stale()
	}
	watchdog := time.AfterFunc(sureWindow, func() { cancel(ErrClaimLost) })
	go func() {
		defer close(exit)
		defer watchdog.Stop()
		ticker := time.NewTicker(s.cfg.heartbeat())
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				bctx, bcancel := bookkeeping(ctx)
				now := s.dbNow(bctx, s.db)
				heldMu.Lock()
				curHeld := *heldAt
				heldMu.Unlock()
				if !now.After(curHeld) {
					now = curHeld.Add(time.Millisecond)
				}
				sent := time.Now()
				res := s.db.WithContext(bctx).Model(&Task{}).
					Where("id = ? AND status = ? AND locked_at = ?", t.ID, StatusRunning, curHeld).
					Update("locked_at", now)
				if res.Error != nil {
					bcancel()
					zlog.Warn("delayed task heartbeat", zlog.Str("kind", t.Kind), zlog.Int("task_id", t.ID), zlog.Err(res.Error))
					continue
				}
				if res.RowsAffected == 0 {
					var status string
					_ = s.db.WithContext(bctx).Model(&Task{}).Where("id = ?", t.ID).Pluck("status", &status).Error
					bcancel()
					if status == StatusCancel {
						cancel(ErrAborted)
					} else {
						cancel(ErrClaimLost)
					}
					return
				}
				bcancel()
				heldMu.Lock()
				*heldAt = now
				heldMu.Unlock()
				if rem := sureWindow - time.Since(sent); rem > 0 {
					watchdog.Reset(rem)
				} else {
					cancel(ErrClaimLost)
					return
				}
			}
		}
	}()
	return func() {
		once.Do(func() { close(done) })
		<-exit
	}
}

func safely(ctx context.Context, h Handler, t *Task) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, t)
}

func clip(msg string) string {
	if len(msg) > 500 {
		return msg[:500]
	}
	return msg
}

// backoff: 1m, 2m, 4m ... capped at 1h.
func backoff(attempts int) time.Duration {
	d := time.Minute << uint(min(attempts-1, 10))
	if d > time.Hour {
		d = time.Hour
	}
	return d
}

// observeEvery spaces the gauge queries: three counts a second per replica
// would be most of a quiet service's query log.
const observeEvery = 15 * time.Second

func (s *Scheduler) observe(ctx context.Context) {
	kinds := s.all()
	if len(kinds) == 0 {
		return
	}
	now := s.dbNow(ctx, s.db)
	var pending, failed int64
	s.db.WithContext(ctx).Model(&Task{}).Where("kind IN ? AND status = ?", kinds, StatusPending).Count(&pending)
	s.db.WithContext(ctx).Model(&Task{}).Where("kind IN ? AND status = ?", kinds, StatusFailed).Count(&failed)
	metricsx.DelayTasksPending.Set(float64(pending))
	metricsx.DelayTasksFailed.Set(float64(failed))
	var oldest struct{ RunAt *time.Time }
	s.db.WithContext(ctx).Model(&Task{}).Select("MIN(run_at) AS run_at").Where("kind IN ? AND status = ? AND run_at <= ?", kinds, StatusPending, now).Scan(&oldest)
	if oldest.RunAt == nil {
		metricsx.DelayTasksOverdue.Set(0)
	} else {
		metricsx.DelayTasksOverdue.Set(now.Sub(oldest.RunAt.UTC()).Seconds())
	}
}

func (s *Scheduler) cleanup(ctx context.Context) {
	kinds := s.all()
	if len(kinds) == 0 {
		return
	}
	const step = 10000
	before := s.dbNow(ctx, s.db).Add(-s.cfg.retention())
	var deleted int64
	for ctx.Err() == nil {
		res := s.db.WithContext(ctx).
			Where("kind IN ? AND status IN ? AND updated_at < ?", kinds, []string{StatusDone, StatusFailed, StatusCancel}, before).
			Limit(step).Delete(&Task{})
		if res.Error != nil {
			zlog.Error("delayed tasks cleanup", zlog.Err(res.Error))
			return
		}
		deleted += res.RowsAffected
		if res.RowsAffected < step {
			break
		}
	}
	if deleted > 0 {
		zlog.Info("delayed tasks cleanup", zlog.Int("deleted", deleted))
	}
}

// Overdue is the age of the oldest due task not yet run, for the
// post-deploy check; 0 when none.
func (s *Scheduler) Overdue(ctx context.Context) (time.Duration, error) {
	kinds := s.all()
	if len(kinds) == 0 {
		return 0, nil
	}
	now := s.dbNow(ctx, s.db)
	var oldest struct{ RunAt *time.Time }
	err := s.db.WithContext(ctx).Model(&Task{}).Select("MIN(run_at) AS run_at").Where("kind IN ? AND status = ? AND run_at <= ?", kinds, StatusPending, now).Scan(&oldest).Error
	if err != nil || oldest.RunAt == nil {
		return 0, err
	}
	return max(now.Sub(oldest.RunAt.UTC()), 0), nil
}

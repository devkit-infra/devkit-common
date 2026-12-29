package kafkax

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// The outbox: an event that belongs with a database change is written to
// the `outbox` table in the same transaction as the change, and a relay in
// the same process publishes the rows to Kafka afterwards. Either both the
// change and the event happen, or neither; a crash between the two cannot
// lose the event or publish it for a change that rolled back. Publish
// (direct) stays for events without a transaction behind them.
//
// Delivery is at least once: a crash after producing but before marking
// the row sent publishes it again, with the same event id, which is why
// consumers deduplicate on ev.ID. Order is per key within a topic, as with
// Publish: rows go out in id order, one replica of the service relays at a
// time, and a row that cannot be sent holds back the later ones of its key.
//
// The relay locks no row. It reads what is due and marks what was sent, with
// a named lock of MySQL (GET_LOCK) around the two, so nothing it does while it
// waits for Kafka is in the way of a business transaction that queues an event
// (until v0.84.0 it published inside a transaction that held the rows FOR
// UPDATE, and with MySQL's default isolation their gap locks made PublishTx
// wait for Kafka: the coupling the outbox is there to remove).
//
// outbox：和数据库变更同属一件事的事件，在变更的事务里写进 outbox 表，进程里的转发器随后
// 发到 Kafka。要么变更和事件都发生，要么都不发生；两者之间崩溃既不会丢事件，也不会为已
// 回滚的变更发事件。没有事务的事件仍用 Publish。至少一次投递，event id 不变，消费者按 ev.ID 去重。
// 同一主题同一个键的事件保持顺序：同一时刻只有一个副本在转发，发不出去的行会挡住同键后面的行。
// 转发器不锁任何行，等 Kafka 的时候不影响业务事务写 outbox。

// OutboxConfig is the `kafka.outbox` section: the relay that publishes
// outbox rows. On by default when the service has both Kafka and MySQL.
type OutboxConfig struct {
	// Enabled: false turns the relay off (a service that only consumes).
	// Default true when kafka and mysql are enabled.
	Enabled *bool `yaml:"enabled"`
	// PollInterval is how often the relay looks for unsent rows when
	// nothing nudged it. Default 500ms; PublishTx nudges it right away, so
	// the usual latency is the commit plus one round.
	PollInterval config.Duration `yaml:"poll_interval"`
	// Batch is how many rows one round takes. Default 100.
	Batch int `yaml:"batch"`
	// Retention is how long sent rows are kept for inspection before the
	// hourly cleanup deletes them. Default 168h (7 days).
	Retention config.Duration `yaml:"retention"`
	// PublishTimeout is how long the cluster may take to confirm what the
	// relay sent. When it does not answer the relay pauses, 1s, 2s, 4s... up
	// to 30s, and the rows stay as they are. A row the cluster refuses (no
	// such topic, no permission, too large) waits by itself, up to 5 minutes
	// between tries (next_attempt_at), so that one broken topic does not hold
	// the others back. Default 10s.
	PublishTimeout config.Duration `yaml:"publish_timeout"`
}

func (c OutboxConfig) enabled() bool { return c.Enabled == nil || *c.Enabled }

// EnabledOrDefault reports whether the relay should run: on unless
// kafka.outbox.enabled is false.
func (c OutboxConfig) EnabledOrDefault() bool  { return c.enabled() }
func (c OutboxConfig) interval() time.Duration { return c.PollInterval.Or(500 * time.Millisecond) }
func (c OutboxConfig) batch() int {
	if c.Batch <= 0 {
		return 100
	}
	return c.Batch
}
func (c OutboxConfig) retention() time.Duration      { return c.Retention.Or(168 * time.Hour) }
func (c OutboxConfig) publishTimeout() time.Duration { return c.PublishTimeout.Or(10 * time.Second) }

// backoff is the wait before the next try of a failed row: 1s, 2s, 4s ...
// capped at 5 minutes.
func backoff(attempts int) time.Duration {
	d := time.Second << uint(min(attempts, 10))
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	return d
}

// OutboxRow is one row of the outbox table (OutboxDDL).
type OutboxRow struct {
	ID      int64  `gorm:"column:id;primaryKey;autoIncrement"`
	Service string `gorm:"column:service"` // who queued it; its relay sends it
	// Tenant is the tenant of the request that queued the event, with
	// tenant.mode request; the relay puts it into the envelope. The column is
	// neither written nor needed otherwise (OutboxTenantColumn).
	Tenant        string     `gorm:"column:tenant_id"`
	EventID       string     `gorm:"column:event_id"`
	Topic         string     `gorm:"column:topic"`
	Key           string     `gorm:"column:msg_key"`
	EventType     string     `gorm:"column:event_type"`
	Payload       []byte     `gorm:"column:payload"`
	Trace         string     `gorm:"column:trace"`
	CreatedAt     time.Time  `gorm:"column:created_at"`
	SentAt        *time.Time `gorm:"column:sent_at"`
	Attempts      int        `gorm:"column:attempts"`
	NextAttemptAt time.Time  `gorm:"column:next_attempt_at"`
	LastError     string     `gorm:"column:last_error"`
}

// TableName is "outbox" in the service's database.
func (OutboxRow) TableName() string { return "outbox" }

// OutboxDDL is the table every database that uses PublishTx needs; the
// project's migrations create it (idl README, 事件规范).
const OutboxDDL = `CREATE TABLE IF NOT EXISTS outbox (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  service     VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '写入这一行的服务，只由它的转发器发送（空：加列前的旧行，不再发送）',
  tenant_id   VARCHAR(63)  NOT NULL DEFAULT '' COMMENT '事件所属租户（tenant.mode request）；一个租户一套部署时为空',
  event_id    CHAR(36)     NOT NULL COMMENT '信封 id，消费者按它去重',
  topic       VARCHAR(128) NOT NULL,
  msg_key     VARCHAR(255) NOT NULL DEFAULT '' COMMENT '分区键（实体 id）',
  event_type  VARCHAR(128) NOT NULL,
  payload     JSON         NOT NULL,
  trace       VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'traceparent，关联发起请求的 trace',
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  sent_at     DATETIME(3)  NULL,
  attempts    INT          NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '失败后退避到这个时间再试',
  last_error  VARCHAR(512) NOT NULL DEFAULT '',
  KEY idx_outbox_unsent (sent_at, next_attempt_at, id),
  KEY idx_outbox_service_unsent (service, sent_at, next_attempt_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`

// OutboxServiceColumn adds the service column (and its index) to an outbox
// table made before it: a service's relay sends only the rows its service
// queued, so a per-service Kafka account that may write only its own topics
// never meets another service's event. Rows from before (empty service) are
// sent by no relay: the relay warns at start while any of them is unsent,
// and they need their service set (or deleting) by hand.
const OutboxServiceColumn = `ALTER TABLE outbox
  ADD COLUMN service VARCHAR(64) NOT NULL DEFAULT '' COMMENT '写入这一行的服务，只由它的转发器发送（空：加列前的旧行，不再发送）' AFTER id,
  ADD KEY idx_outbox_service_unsent (service, sent_at, next_attempt_at, id)`

// OutboxTenantColumn adds the tenant column to an outbox table made before
// it. Only tenant.mode request needs it: there an event is the tenant's of the
// request that queued it, which the relay, running later and for every
// tenant, has to be told by the row. EnsureFrameworkTables adds it where auto
// migrate is on and names it where it is not.
const OutboxTenantColumn = `ALTER TABLE outbox
  ADD COLUMN tenant_id VARCHAR(63) NOT NULL DEFAULT '' COMMENT '事件所属租户（tenant.mode request）；一个租户一套部署时为空' AFTER service`

// PublishTx writes the event into the outbox table within tx (a *gorm.DB
// inside Transaction, or repo.WithTx's handle) so that it is published
// if and only if the transaction commits. The relay sends it right after.
//
// PublishTx 在事务 tx 里把事件写进 outbox 表：事务提交才会发出，回滚就没有。转发器随后发送。
func (c *Client) PublishTx(ctx context.Context, tx *gorm.DB, topic, key, eventType string, data any) error {
	if tx == nil {
		return errors.New("kafkax: PublishTx needs the transaction's *gorm.DB")
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("kafkax: encode %s: %w", eventType, err)
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	now := time.Now()
	row := &OutboxRow{Service: c.service, EventID: uuid.NewString(), Topic: topic, Key: key, EventType: eventType, Payload: payload, Trace: carrier.Get("traceparent"), CreatedAt: now, NextAttemptAt: now}
	insert := tx.WithContext(ctx)
	if c.perRequest {
		if row.Tenant, err = c.eventTenant(ctx); err != nil {
			return fmt.Errorf("kafkax: outbox insert %s: %w", eventType, err)
		}
	} else {
		// One tenant, one deployment: the column is not written, so that a
		// table from before it needs no change.
		insert = insert.Omit("tenant_id")
	}
	if err := insert.Create(row).Error; err != nil {
		return fmt.Errorf("kafkax: outbox insert %s: %w", eventType, err)
	}
	zlog.Ctx(ctx).Info("event queued", zlog.Str("topic", topic), zlog.Str("type", eventType), zlog.Str("key", key), zlog.Str("event_id", row.EventID))
	c.nudge()
	return nil
}

func (c *Client) nudge() {
	c.outboxMu.Lock()
	ch := c.outboxNudge
	c.outboxMu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// StartOutbox runs the relay until ctx ends: every round takes up to
// cfg.Batch unsent rows of this service in the order they were queued,
// publishes them and marks them sent. Only one replica of the service relays
// at a time; the others look again at their next round. Sent rows older than
// the retention are deleted hourly. The runtime starts it when the service has
// Kafka and MySQL; StopOutbox waits for the current round.
func (c *Client) StartOutbox(ctx context.Context, db *gorm.DB, cfg OutboxConfig) {
	ctx, cancel := context.WithCancel(ctx)
	c.outboxMu.Lock()
	c.outboxNudge = make(chan struct{}, 1)
	c.outboxStop = cancel
	c.outboxCfg = cfg
	nudge := c.outboxNudge
	c.outboxMu.Unlock()
	c.outboxWG.Add(1)
	go func() {
		defer c.outboxWG.Done()
		ticker := time.NewTicker(cfg.interval())
		defer ticker.Stop()
		cleanup := time.NewTicker(time.Hour)
		defer cleanup.Stop()
		zlog.Info("outbox relay on", zlog.Dur("poll_interval", cfg.interval()), zlog.Int("batch", int64(cfg.batch())), zlog.Dur("retention", cfg.retention()))
		if n, err := unownedOutboxRows(ctx, db); err == nil && n > 0 {
			zlog.Warn("outbox holds unsent rows without a service (queued before the service column); no relay sends them: set their service or delete them", zlog.Int("rows", n))
		}
		away := 0 // rounds in a row that found the cluster away
		for {
			for ctx.Err() == nil {
				n, err := c.relayOnce(ctx, db, cfg.batch())
				if errors.Is(err, errClusterAway) {
					away++
				} else {
					away = 0
				}
				if err != nil && ctx.Err() == nil {
					zlog.Error("outbox relay round", zlog.Err(err))
				}
				if err != nil || n < cfg.batch() {
					break
				}
			}
			c.observeOutbox(ctx, db)
			if away > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(min(time.Second<<min(away-1, 5), 30*time.Second)):
				}
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-nudge:
			case <-ticker.C:
			case <-cleanup.C:
				c.cleanupOutbox(ctx, db, cfg.retention())
			}
		}
	}()
}

// StopOutbox stops the relay and waits for the round in progress: what the
// cluster has taken by then is marked sent.
func (c *Client) StopOutbox() {
	c.outboxMu.Lock()
	stop := c.outboxStop
	c.outboxStop = nil
	c.outboxMu.Unlock()
	if stop != nil {
		stop()
	}
	c.outboxWG.Wait()
}

// errClusterAway ends a round in which the cluster did not answer: that says
// nothing about the rows, and they are left as they are.
var errClusterAway = errors.New("kafka does not answer; the events stay in the outbox")

// relayOnce publishes one batch, if no other replica of the service is doing
// so; it returns how many rows it looked at.
func (c *Client) relayOnce(ctx context.Context, db *gorm.DB, batch int) (n int, err error) {
	err = db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
		// A named lock belongs to the connection: it is free again when a
		// replica dies. Names are the server's, hence the database in it.
		const name = "CONCAT('outbox:', SHA1(CONCAT(DATABASE(), '/', ?)))"
		conn = conn.Session(&gorm.Session{NewDB: true})
		var got, freed sql.NullInt64
		if err := conn.Raw("SELECT GET_LOCK("+name+", 0)", c.service).Row().Scan(&got); err != nil {
			return err
		}
		if got.Int64 != 1 {
			return nil // another replica is at it
		}
		defer func() {
			// A connection that cannot answer this is broken, and MySQL
			// frees the lock with it.
			done, cancel := outcome(ctx)
			defer cancel()
			_ = conn.WithContext(done).Raw("SELECT RELEASE_LOCK("+name+")", c.service).Row().Scan(&freed)
		}()
		n, err = c.relayBatch(ctx, conn, batch)
		return err
	})
	return n, err
}

// outcome is the ctx for writing down what became of rows that were sent:
// it has to be written also when the relay was told to stop meanwhile.
func outcome(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

func (c *Client) relayBatch(ctx context.Context, conn *gorm.DB, batch int) (int, error) {
	now := time.Now()
	unsent := func() *gorm.DB {
		return conn.WithContext(ctx).Model(&OutboxRow{}).Where("service = ? AND sent_at IS NULL", c.service)
	}
	// Rows that wait for their next try hold back the later ones of their key.
	var held []struct {
		Topic string
		Key   string `gorm:"column:msg_key"`
	}
	if err := unsent().Where("next_attempt_at > ?", now).Distinct("topic", "msg_key").Limit(1000).Scan(&held).Error; err != nil {
		return 0, err
	}
	q := unsent().Where("next_attempt_at <= ?", now)
	if len(held) > 0 {
		keys := make([][]any, len(held))
		for i, h := range held {
			keys[i] = []any{h.Topic, h.Key}
		}
		q = q.Where("(topic, msg_key) NOT IN ?", keys)
	}
	if topics := c.brokenTopics(now); len(topics) > 0 {
		q = q.Where("topic NOT IN ?", topics)
	}
	var rows []OutboxRow
	if err := q.Order("id").Limit(batch).Find(&rows).Error; err != nil {
		return 0, err
	}

	// In waves: the first row of every key together, then the second ones. A
	// key's next event is not sent before the one in front of it has arrived.
	for left := rows; len(left) > 0; {
		var wave, behind []OutboxRow
		first := map[[2]string]bool{}
		for _, r := range left {
			if k := [2]string{r.Topic, r.Key}; !first[k] {
				first[k] = true
				wave = append(wave, r)
			} else {
				behind = append(behind, r)
			}
		}
		refusedKey, refusedTopic := map[[2]string]bool{}, map[string]bool{}
		var sent []int64
		var away error
		for i, err := range c.produceRows(ctx, wave) {
			r := &wave[i]
			if err == nil {
				sent = append(sent, r.ID)
				c.mendTopic(r.Topic)
				metricsx.KafkaOutboxPublished.WithLabelValues(r.Topic, "ok").Inc()
				continue
			}
			metricsx.KafkaOutboxPublished.WithLabelValues(r.Topic, "error").Inc()
			byTopic := topicRefused(err)
			if !byTopic && !recordRefused(err) {
				away = err
				continue
			}
			// The topic's first row stands for all of them.
			if refusedTopic[r.Topic] {
				continue
			}
			if refusedKey[[2]string{r.Topic, r.Key}] = true; byTopic {
				refusedTopic[r.Topic] = true
				c.breakTopic(r.Topic)
			}
			if e := c.postpone(ctx, conn, r, err); e != nil {
				return len(rows), errors.Join(e, markSent(ctx, conn, sent))
			}
		}
		if err := markSent(ctx, conn, sent); err != nil {
			return len(rows), err
		}
		if away != nil {
			return len(rows), fmt.Errorf("%w: %w", errClusterAway, away)
		}
		left = left[:0:0]
		for _, r := range behind {
			if !refusedTopic[r.Topic] && !refusedKey[[2]string{r.Topic, r.Key}] {
				left = append(left, r)
			}
		}
	}
	return len(rows), nil
}

func markSent(ctx context.Context, conn *gorm.DB, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	done, cancel := outcome(ctx)
	defer cancel()
	return conn.WithContext(done).Model(&OutboxRow{}).Where("id IN ?", ids).
		Updates(map[string]any{"sent_at": time.Now(), "attempts": gorm.Expr("attempts + 1"), "last_error": ""}).Error
}

// What the cluster says about one event, and about a topic (it holds for
// every event of the topic). Anything else is about the cluster itself or the
// way to it.
func recordRefused(err error) bool {
	return oneOf(err, kerr.MessageTooLarge, kerr.RecordListTooLarge, kerr.InvalidRecord, kerr.InvalidTimestamp, kerr.PolicyViolation)
}

func topicRefused(err error) bool {
	return oneOf(err, kerr.UnknownTopicOrPartition, kerr.TopicAuthorizationFailed, kerr.InvalidTopicException)
}

func oneOf(err error, any ...error) bool {
	return slices.ContainsFunc(any, func(e error) bool { return errors.Is(err, e) })
}

// postpone keeps a row the cluster refused for a later try.
func (c *Client) postpone(ctx context.Context, conn *gorm.DB, r *OutboxRow, cause error) error {
	zlog.Error("outbox publish failed", zlog.Str("topic", r.Topic), zlog.Str("type", r.EventType), zlog.Str("event_id", r.EventID), zlog.Int("attempts", int64(r.Attempts+1)), zlog.Err(cause))
	done, cancel := outcome(ctx)
	defer cancel()
	return conn.WithContext(done).Model(&OutboxRow{}).Where("id = ?", r.ID).
		Updates(map[string]any{"attempts": r.Attempts + 1, "last_error": clip(cause.Error(), 500), "next_attempt_at": time.Now().Add(backoff(r.Attempts + 1))}).Error
}

// brokenTopic is a topic the cluster refused: its rows are not tried one by
// one but not at all until until, or a backlog for a topic that is missing
// would keep every round of the others waiting.
type brokenTopic struct {
	tries int
	until time.Time
}

func (c *Client) brokenTopics(now time.Time) []string {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	var out []string
	for t, b := range c.outboxBroken {
		if now.Before(b.until) {
			out = append(out, t)
		}
	}
	return out
}

func (c *Client) breakTopic(t string) {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	if c.outboxBroken == nil {
		c.outboxBroken = map[string]brokenTopic{}
	}
	b := c.outboxBroken[t]
	b.tries++
	b.until = time.Now().Add(backoff(b.tries))
	c.outboxBroken[t] = b
}

func (c *Client) mendTopic(t string) {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	delete(c.outboxBroken, t)
}

// produceRows sends rows with the same envelope as Publish, each under the
// trace of the request that queued it, and returns an error or nil for each.
func (c *Client) produceRows(ctx context.Context, rows []OutboxRow) []error {
	c.outboxMu.Lock()
	timeout := c.outboxCfg.publishTimeout()
	c.outboxMu.Unlock()
	errs := make([]error, len(rows))
	recs, at := make([]*kgo.Record, 0, len(rows)), make([]int, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		tenant := c.tenant
		if c.perRequest {
			tenant = row.Tenant // of the request that queued it; a row from before the mode has none and is refused by the consumer
		}
		value, err := json.Marshal(Event{ID: row.EventID, Type: row.EventType, TenantID: tenant, Time: row.CreatedAt.UnixMilli(), Data: row.Payload})
		if err != nil {
			errs[i] = fmt.Errorf("%w: %w", kerr.InvalidRecord, err)
			continue
		}
		pctx := ctx
		if row.Trace != "" {
			pctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": row.Trace})
		}
		recs, at = append(recs, &kgo.Record{
			Topic:   row.Topic,
			Key:     []byte(row.Key),
			Value:   value,
			Context: pctx,
			Headers: []kgo.RecordHeader{
				{Key: "content-type", Value: []byte("application/json")},
				{Key: "event-type", Value: []byte(row.EventType)},
				{Key: "outbox-id", Value: []byte(fmt.Sprint(row.ID))},
			},
		}), append(at, i)
	}
	if len(recs) == 0 {
		return errs
	}
	for j, err := range c.produce(timeout, recs...) {
		row := &rows[at[j]]
		if errs[at[j]] = err; err == nil {
			zlog.Ctx(recs[j].Context).Info("event published", zlog.Str("topic", row.Topic), zlog.Str("type", row.EventType), zlog.Str("key", row.Key), zlog.Str("event_id", row.EventID), zlog.Dur("queued", time.Since(row.CreatedAt)))
		}
	}
	return errs
}

func (c *Client) observeOutbox(ctx context.Context, db *gorm.DB) {
	var pending int64
	if err := db.WithContext(ctx).Model(&OutboxRow{}).Where("service = ? AND sent_at IS NULL", c.service).Count(&pending).Error; err != nil {
		return
	}
	metricsx.KafkaOutboxPending.Set(float64(pending))
	var oldest struct{ CreatedAt *time.Time }
	db.WithContext(ctx).Model(&OutboxRow{}).Select("MIN(created_at) AS created_at").Where("service = ? AND sent_at IS NULL", c.service).Scan(&oldest)
	if oldest.CreatedAt == nil {
		metricsx.KafkaOutboxOldestAge.Set(0)
	} else {
		metricsx.KafkaOutboxOldestAge.Set(time.Since(*oldest.CreatedAt).Seconds())
	}
}

// unownedOutboxRows counts the unsent rows queued before the service
// column (empty service): since v0.73.0 no relay sends them.
func unownedOutboxRows(ctx context.Context, db *gorm.DB) (int64, error) {
	var n int64
	err := db.WithContext(ctx).Model(&OutboxRow{}).Where("service = '' AND sent_at IS NULL").Count(&n).Error
	return n, err
}

// cleanupOutbox deletes the sent rows past the retention, in steps, so that
// no statement holds many locks for long.
func (c *Client) cleanupOutbox(ctx context.Context, db *gorm.DB, retention time.Duration) {
	const step = 10000
	var deleted int64
	for before := time.Now().Add(-retention); ctx.Err() == nil; {
		res := db.WithContext(ctx).Where("sent_at IS NOT NULL AND sent_at < ?", before).Limit(step).Delete(&OutboxRow{})
		if res.Error != nil {
			zlog.Error("outbox cleanup", zlog.Err(res.Error))
			return
		}
		if deleted += res.RowsAffected; res.RowsAffected < step {
			break
		}
	}
	if deleted > 0 {
		zlog.Info("outbox cleanup", zlog.Int("deleted", deleted))
	}
}

// outboxState lives on the Client; declared here to keep the outbox in one file.
type outboxState struct {
	outboxMu    sync.Mutex
	outboxNudge chan struct{}
	outboxStop  context.CancelFunc
	outboxCfg   OutboxConfig
	// outboxBroken: topics the cluster refused, by name.
	outboxBroken map[string]brokenTopic
	outboxWG     sync.WaitGroup
}

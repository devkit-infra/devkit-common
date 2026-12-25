package kafkax

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

// TestOutbox runs the relay against a real MySQL (MYSQL_TEST_DSN_ROOT, as
// the mysqlx integration test) and an in-process Kafka: a row queued in a
// committed transaction is published once with its event id; a row in a
// rolled-back transaction never is; a broken topic is retried, not lost.
func TestOutbox(t *testing.T) {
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
	for _, q := range []string{"DROP DATABASE IF EXISTS kafkax_outbox", "CREATE DATABASE kafkax_outbox"} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS kafkax_outbox")
	db, err := gorm.Open(mysql.Open(root+"kafkax_outbox?parseTime=true&charset=utf8mb4"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(OutboxDDL).Error; err != nil {
		t.Fatal(err)
	}

	cl := cluster(t, "events.wallet")
	cfg := Config{Enabled: true, Brokers: cl.ListenAddrs()}
	c, err := Open(context.Background(), cfg.Static(), cfg, "wallet", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var mu sync.Mutex
	var got []Event
	c.Subscribe("events.wallet", func(ctx context.Context, ev *Event) error {
		mu.Lock()
		got = append(got, *ev)
		mu.Unlock()
		return nil
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	interval := config.Duration(50 * time.Millisecond)
	c.StartOutbox(context.Background(), db, OutboxConfig{PollInterval: interval, Batch: 10, PublishTimeout: config.Duration(time.Second)})
	defer c.StopOutbox()

	// committed: queued in the transaction, published by the relay
	type debited struct {
		UID    int64  `json:"uid"`
		Amount string `json:"amount"`
	}
	var queued OutboxRow
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY)").Error; err != nil {
			return err
		}
		if err := c.PublishTx(context.Background(), tx, "events.wallet", "7", "wallet.debited", debited{UID: 7, Amount: "12.34"}); err != nil {
			return err
		}
		return tx.Order("id DESC").First(&queued).Error
	})
	if err != nil {
		t.Fatal(err)
	}
	// rolled back: never published
	_ = db.Transaction(func(tx *gorm.DB) error {
		if err := c.PublishTx(context.Background(), tx, "events.wallet", "8", "wallet.debited", debited{UID: 8}); err != nil {
			return err
		}
		return errors.New("business rule failed")
	})
	// a topic that does not exist: retried, attempts counted, not lost
	badTopic := "events.nowhere"
	if err := db.Transaction(func(tx *gorm.DB) error {
		return c.PublishTx(context.Background(), tx, badTopic, "9", "x", debited{UID: 9})
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("published %d events, want 1 (the committed one): %+v", len(got), got)
	}
	ev := got[0]
	if ev.ID != queued.EventID || ev.Type != "wallet.debited" || ev.TenantID != "tenant_a" || ev.Key != "7" {
		t.Fatalf("envelope %+v, queued %+v", ev, queued)
	}
	var d debited
	if err := ev.Decode(&d); err != nil || d.UID != 7 || d.Amount != "12.34" {
		t.Fatalf("data %+v %v", d, err)
	}
	// marked sent when the round has the answer for every event of it, the
	// one for the topic that does not exist included
	var sent OutboxRow
	for time.Now().Before(deadline) {
		if err := db.Where("event_id = ?", queued.EventID).First(&sent).Error; err != nil {
			t.Fatal(err)
		}
		if sent.SentAt != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if sent.SentAt == nil || sent.Attempts != 1 {
		t.Fatalf("sent row %+v", sent)
	}
	var unsent int64
	db.Model(&OutboxRow{}).Where("sent_at IS NULL").Count(&unsent)
	if unsent != 1 {
		t.Fatalf("%d unsent rows, want 1 (the bad topic)", unsent)
	}
	var bad OutboxRow
	for time.Now().Before(deadline) {
		db.Where("topic = ?", badTopic).First(&bad)
		if bad.Attempts >= 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if bad.Attempts < 1 || bad.LastError == "" || !bad.NextAttemptAt.After(bad.CreatedAt) {
		t.Fatalf("bad topic row not retried with backoff: %+v", bad)
	}
	var rolledBack int64
	db.Model(&OutboxRow{}).Where("msg_key = ?", "8").Count(&rolledBack)
	if rolledBack != 0 {
		t.Fatal("rolled back row must not exist")
	}
}

// A relay sends only the rows its service queued: never another service's,
// nor the rows from before the service column (empty service), which
// unownedOutboxRows counts for the warning at start; the column comes to an
// old table once (the second ALTER is a duplicate column, 1060).
func TestOutboxOwnRows(t *testing.T) {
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
	for _, q := range []string{"DROP DATABASE IF EXISTS kafkax_outbox_own", "CREATE DATABASE kafkax_outbox_own"} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	defer admin.Exec("DROP DATABASE IF EXISTS kafkax_outbox_own")
	db, err := gorm.Open(mysql.Open(root+"kafkax_outbox_own?parseTime=true&charset=utf8mb4"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	// an outbox from before the column, then the column added (twice: the race of two services)
	old := strings.Replace(strings.Replace(OutboxDDL, "  service     VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '写入这一行的服务，只由它的转发器发送（空：加列前的旧行，不再发送）',\n", "", 1),
		",\n  KEY idx_outbox_service_unsent (service, sent_at, next_attempt_at, id)", "", 1)
	if strings.Contains(old, "service") {
		t.Fatal("old DDL still has the column")
	}
	if err := db.Exec(old).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO outbox (event_id, topic, event_type, payload) VALUES ('legacy-1', 'events.wallet', 'wallet.x', '{}')").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(OutboxServiceColumn).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(OutboxServiceColumn).Error; err == nil {
		t.Fatal("second ALTER succeeded")
	}

	cl := cluster(t, "events.wallet")
	cfg := Config{Enabled: true, Brokers: cl.ListenAddrs()}
	c, err := Open(context.Background(), cfg.Static(), cfg, "ser-wallet", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := db.Transaction(func(tx *gorm.DB) error {
		return c.PublishTx(context.Background(), tx, "events.wallet", "1", "wallet.changed", map[string]int{"a": 1})
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO outbox (service, event_id, topic, event_type, payload) VALUES ('ser-member', 'other-1', 'events.wallet', 'member.x', '{}')").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := c.relayOnce(context.Background(), db, 100); err != nil {
		t.Fatal(err)
	}
	var rows []OutboxRow
	db.Order("id").Find(&rows)
	got := map[string]bool{}
	for _, r := range rows {
		got[r.Service+"/"+r.EventType] = r.SentAt != nil
	}
	want := map[string]bool{"/wallet.x": false, "ser-wallet/wallet.changed": true, "ser-member/member.x": false}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s sent=%v; all: %v", k, got[k], got)
		}
	}
	if n, err := unownedOutboxRows(context.Background(), db); err != nil || n != 1 {
		t.Fatalf("unowned unsent rows = %d, %v; want 1", n, err)
	}
}

// outboxDB is a database with the outbox table on MYSQL_TEST_DSN_ROOT.
func outboxDB(t *testing.T, name string) *gorm.DB {
	t.Helper()
	root := os.Getenv("MYSQL_TEST_DSN_ROOT")
	if root == "" {
		t.Skip("MYSQL_TEST_DSN_ROOT not set")
	}
	zlogtest.Discard(t)
	admin, err := sql.Open("mysql", root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec("DROP DATABASE IF EXISTS " + name); admin.Close() })
	for _, q := range []string{"DROP DATABASE IF EXISTS " + name, "CREATE DATABASE " + name} {
		if _, err := admin.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(root+name+"?parseTime=true&charset=utf8mb4"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(OutboxDDL).Error; err != nil {
		t.Fatal(err)
	}
	return db
}

func outboxClient(t *testing.T, cl *kfake.Cluster) *Client {
	t.Helper()
	cfg := Config{Enabled: true, Brokers: cl.ListenAddrs(), PublishTimeout: config.Duration(time.Second)}
	c, err := Open(context.Background(), cfg.Static(), cfg, "wallet", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	c.outboxCfg = OutboxConfig{PublishTimeout: config.Duration(time.Second)}
	t.Cleanup(func() { c.Close() })
	return c
}

func queue(t *testing.T, c *Client, db *gorm.DB, topic, key string, n int) {
	t.Helper()
	if err := c.PublishTx(context.Background(), db, topic, key, "x", map[string]any{"n": n}); err != nil {
		t.Fatal(err)
	}
}

// sentOrder is what the topic holds, per key, in the order of each partition.
func sentOrder(t *testing.T, cl *kfake.Cluster, topic string, want int) map[string][]int {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, total := map[string][]int{}, 0
	for total < want && ctx.Err() == nil {
		reader.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			var ev Event
			var d struct{ N int }
			_ = json.Unmarshal(r.Value, &ev)
			_ = ev.Decode(&d)
			got[string(r.Key)] = append(got[string(r.Key)], d.N)
			total++
		})
	}
	return got
}

// TestOutboxDoesNotHoldUpBusinessTransactions: Kafka does not answer, and
// the relay is waiting for it. A transaction that queues an event meanwhile
// must not wait too: that is what the outbox is for.
func TestOutboxDoesNotHoldUpBusinessTransactions(t *testing.T) {
	db := outboxDB(t, "kafkax_outbox_wait")
	cl := cluster(t, "events.wallet")
	c := outboxClient(t, cl)
	queue(t, c, db, "events.wallet", "1", 1)
	asked, answer := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cl.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cl.KeepControl()
		once.Do(func() { close(asked) })
		cl.SleepControl(func() { <-answer })
		return nil, nil, false
	})
	round := make(chan error, 1)
	go func() { _, err := c.relayOnce(context.Background(), db, 100); round <- err }()
	<-asked

	begun := time.Now()
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET SESSION innodb_lock_wait_timeout = 1").Error; err != nil {
			return err
		}
		return c.PublishTx(context.Background(), tx, "events.wallet", "1", "x", map[string]any{"n": 2})
	}); err != nil || time.Since(begun) > 500*time.Millisecond {
		t.Fatalf("the business transaction took %s: %v", time.Since(begun), err)
	}
	// a second replica finds the first one at work and leaves the rows to it
	other := outboxClient(t, cl)
	if n, err := other.relayOnce(context.Background(), db, 100); n != 0 || err != nil {
		t.Fatalf("a second relay at the same time: %d rows, %v", n, err)
	}
	close(answer)
	if err := <-round; err != nil {
		t.Fatal(err)
	}
}

// TestOutboxKeepsTheOrderOfAKey: also when an event in the middle cannot be
// sent at first, and with two replicas relaying in turn.
func TestOutboxKeepsTheOrderOfAKey(t *testing.T) {
	db := outboxDB(t, "kafkax_outbox_order")
	cl := cluster(t, "events.wallet")
	a, b := outboxClient(t, cl), outboxClient(t, cl)
	for n := 1; n <= 3; n++ {
		if n == 2 {
			if err := a.PublishTx(context.Background(), db, "events.wallet", "1", "x", map[string]any{"n": n, "tag": "refuse-me"}); err != nil {
				t.Fatal(err)
			}
		} else {
			queue(t, a, db, "events.wallet", "1", n)
		}
		queue(t, a, db, "events.wallet", "2", n)
	}
	var refused atomic.Bool
	cl.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cl.KeepControl()
		if refused.Load() {
			return nil, nil, false
		}
		p := req.(*kmsg.ProduceRequest)
		hit := false
		for _, tp := range p.Topics {
			for _, pt := range tp.Partitions {
				if strings.Contains(string(pt.Records), "refuse-me") {
					hit = true
				}
			}
		}
		if !hit || !refused.CompareAndSwap(false, true) {
			return nil, nil, false
		}
		resp := p.ResponseKind().(*kmsg.ProduceResponse)
		for _, tp := range p.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic, rt.TopicID = tp.Topic, tp.TopicID
			for _, pt := range tp.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition = pt.Partition
				if strings.Contains(string(pt.Records), "refuse-me") {
					rp.ErrorCode = kerr.MessageTooLarge.Code
				} else {
					// Let franz-go retry sibling partitions in this batched request against kfake.
					rp.ErrorCode = kerr.RequestTimedOut.Code
				}
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})
	relay := func() {
		for _, c := range []*Client{a, b} {
			if _, err := c.relayOnce(context.Background(), db, 100); err != nil {
				t.Fatal(err)
			}
		}
	}
	relay()
	if !refused.Load() {
		t.Fatal("the test refused nothing")
	}
	var unsent []OutboxRow
	db.Where("sent_at IS NULL").Order("id").Find(&unsent)
	if len(unsent) != 2 || unsent[0].Attempts != 1 || unsent[0].LastError == "" || unsent[1].Attempts != 0 {
		t.Fatalf("the refused event waits, and the one behind it with it: %+v", unsent)
	}
	// Key 2 was not held up by key 1's refused row.
	if got := sentOrder(t, cl, "events.wallet", 3); !slices.Equal(got["2"], []int{1, 2, 3}) {
		t.Fatalf("key 2 while key 1 waits: %v", got)
	}
	db.Exec("UPDATE outbox SET next_attempt_at = created_at") // its time has come
	relay()
	got := sentOrder(t, cl, "events.wallet", 6)
	if !slices.Equal(got["1"], []int{1, 2, 3}) || !slices.Equal(got["2"], []int{1, 2, 3}) {
		t.Fatalf("order: %v", got)
	}
}

// TestOutboxClusterAway: no answer says nothing about the rows. They are not
// marked as failed one by one, and go out when the cluster is back.
func TestOutboxClusterAway(t *testing.T) {
	db := outboxDB(t, "kafkax_outbox_away")
	cl := cluster(t, "events.wallet")
	c := outboxClient(t, cl)
	for n := 1; n <= 5; n++ {
		queue(t, c, db, "events.wallet", "1", n)
	}
	var away atomic.Bool
	away.Store(true)
	cl.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cl.KeepControl()
		if away.Load() {
			return nil, errors.New("gone"), true // closes the connection
		}
		return nil, nil, false
	})
	if _, err := c.relayOnce(context.Background(), db, 100); !errors.Is(err, errClusterAway) {
		t.Fatalf("want errClusterAway, got %v", err)
	}
	var touched int64
	db.Model(&OutboxRow{}).Where("attempts > 0 OR sent_at IS NOT NULL").Count(&touched)
	if touched != 0 {
		t.Fatalf("%d rows were touched", touched)
	}
	away.Store(false)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := c.relayOnce(context.Background(), db, 100); err == nil {
			break
		}
	}
	if got := sentOrder(t, cl, "events.wallet", 5); !slices.Equal(got["1"], []int{1, 2, 3, 4, 5}) {
		t.Fatalf("after the outage: %v", got)
	}
}

// TestOutboxBrokenTopic: a backlog for a topic that does not exist is not
// tried row by row, and the other topics go on.
func TestOutboxBrokenTopic(t *testing.T) {
	db := outboxDB(t, "kafkax_outbox_broken")
	cl := cluster(t, "events.wallet")
	c := outboxClient(t, cl)
	for n := 0; n < 20; n++ {
		queue(t, c, db, "events.nowhere", fmt.Sprint(n), n)
	}
	queue(t, c, db, "events.wallet", "1", 1)
	for i := 0; i < 3; i++ {
		if _, err := c.relayOnce(context.Background(), db, 10); err != nil {
			t.Fatal(err)
		}
	}
	var tried int64
	db.Model(&OutboxRow{}).Where("topic = 'events.nowhere' AND attempts > 0").Count(&tried)
	if tried != 1 {
		t.Fatalf("%d rows of the missing topic were tried, one is enough to know", tried)
	}
	if got := sentOrder(t, cl, "events.wallet", 1); len(got["1"]) != 1 {
		t.Fatal("the healthy topic waited behind the broken one")
	}
}

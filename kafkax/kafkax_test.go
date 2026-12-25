package kafkax

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func cluster(t *testing.T, topics ...string) *kfake.Cluster {
	t.Helper()
	c, err := kfake.NewCluster(kfake.SeedTopics(-1, topics...), kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	return rec
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestConfigAndTarget(t *testing.T) {
	var c Config
	if c.Validate() != nil {
		t.Fatal("disabled is valid")
	}
	c.Enabled = true
	if got := c.Static().Brokers; len(got) != 1 || got[0] != "127.0.0.1:9092" {
		t.Errorf("default broker: %v", got)
	}
	c.Source = "cloud"
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "kafka.source") {
		t.Errorf("bad source: %v", err)
	}
	if c.retries() != defaultRetries {
		t.Errorf("retries default %d", c.retries())
	}
}

func TestPublishAndConsumeWithTheTrace(t *testing.T) {
	zlogtest.Discard(t)
	rec := recordSpans(t)
	cl := cluster(t, "events.member", "events.member.dlq")
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, Config{Enabled: true}, "notify", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var got atomic.Pointer[Event]
	var gotTrace atomic.Value
	c.Subscribe("events.member", func(ctx context.Context, ev *Event) error {
		gotTrace.Store(trace.SpanContextFromContext(ctx).TraceID().String())
		got.Store(ev)
		return nil
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Publish inside a span: the consumer's span must be in the same trace.
	ctx, span := otel.Tracer("test").Start(context.Background(), "request")
	if err := c.Publish(ctx, "events.member", "2", "member.updated", map[string]any{"uid": 2, "username": "robert"}); err != nil {
		t.Fatal(err)
	}
	span.End()

	waitFor(t, "the event", func() bool { return got.Load() != nil })
	ev := got.Load()
	if ev.Type != "member.updated" || ev.TenantID != "tenant_a" || ev.Key != "2" || ev.ID == "" || ev.Time == 0 || ev.Topic != "events.member" {
		t.Errorf("envelope: %+v", ev)
	}
	var data struct {
		UID      int    `json:"uid"`
		Username string `json:"username"`
	}
	if err := ev.Decode(&data); err != nil || data.Username != "robert" {
		t.Errorf("data: %+v %v", data, err)
	}
	if gotTrace.Load() != span.SpanContext().TraceID().String() {
		t.Errorf("consumer trace %v, producer trace %s", gotTrace.Load(), span.SpanContext().TraceID())
	}
	waitFor(t, "spans", func() bool { return len(rec.Ended()) >= 3 })
}

func TestFailingHandlerGoesToTheDLQ(t *testing.T) {
	zlogtest.Discard(t)
	cl := cluster(t, "events.wallet", "events.wallet.dlq")
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, Config{Enabled: true, MaxRetries: 2}, "report", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var attempts atomic.Int32
	c.Subscribe("events.wallet", func(ctx context.Context, ev *Event) error {
		attempts.Add(1)
		if ev.Type == "wallet.boom" {
			return errors.New("cannot")
		}
		return nil
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(context.Background(), "events.wallet", "7", "wallet.boom", map[string]int{"x": 1}); err != nil {
		t.Fatal(err)
	}

	// Read the DLQ with a plain client.
	reader, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...), kgo.ConsumeTopics("events.wallet.dlq"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fetches := reader.PollFetches(ctx)
	recs := fetches.Records()
	if len(recs) != 1 {
		t.Fatalf("dlq records: %d", len(recs))
	}
	var parked Event
	if err := json.Unmarshal(recs[0].Value, &parked); err != nil || parked.Type != "wallet.boom" {
		t.Errorf("parked: %+v %v", parked, err)
	}
	headers := map[string]string{}
	for _, h := range recs[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["error"] != "cannot" || headers["source-topic"] != "events.wallet" || headers["consumer"] != "report" {
		t.Errorf("dlq headers: %v", headers)
	}
	if attempts.Load() != 2 {
		t.Errorf("retried %d times, want 2", attempts.Load())
	}
}

func TestCloseStopsConsumers(t *testing.T) {
	zlogtest.Discard(t)
	cl := cluster(t, "events.x")
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, Config{Enabled: true}, "svc", "")
	if err != nil {
		t.Fatal(err)
	}
	c.Subscribe("events.x", func(ctx context.Context, ev *Event) error { return nil })
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close hangs")
	}
}

func TestPublishTimesOutWhileClusterIsDown(t *testing.T) {
	zlogtest.Discard(t)
	cl, err := kfake.NewCluster(kfake.SeedTopics(-1, "events.bet"), kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Enabled: true, PublishTimeout: config.Duration(time.Second)}
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, cfg, "bet", "tenant_a")
	if err != nil {
		cl.Close()
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Publish(context.Background(), "events.bet", "1", "bet.placed", map[string]int{"n": 1}); err != nil {
		cl.Close()
		t.Fatal(err)
	}
	cl.Close()

	begin := time.Now()
	err = c.Publish(context.Background(), "events.bet", "1", "bet.placed", map[string]int{"n": 2})
	if !errors.Is(err, ErrPublishTimeout) {
		t.Fatalf("Publish err = %v, want ErrPublishTimeout", err)
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Fatalf("Publish took %s during outage", took)
	}
}

func TestStartRefusesMissingDLQOutsideLocal(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv("APP_ENV", "prod")
	cl := cluster(t, "events.pay")
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, Config{Enabled: true}, "pay", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Subscribe("events.pay", func(ctx context.Context, ev *Event) error { return nil })
	if err := c.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "events.pay.dlq") {
		t.Fatalf("Start without dlq topic in prod: %v", err)
	}
}

func TestEventIsKeptWhenDLQCannotBeWritten(t *testing.T) {
	zlogtest.Discard(t)
	cl := cluster(t, "events.pay") // no events.pay.dlq
	target := Target{Brokers: cl.ListenAddrs()}
	cfg := Config{Enabled: true, MaxRetries: 1, PublishTimeout: config.Duration(time.Second)}
	c, err := Open(context.Background(), target, cfg, "wallet", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	c.Subscribe("events.pay", func(ctx context.Context, ev *Event) error {
		attempts.Add(1)
		return errors.New("database is down")
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(context.Background(), "events.pay", "42", "deposit.paid", map[string]int{"amount": 100}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "at least two delivery polls", func() bool { return attempts.Load() >= 2 })

	adm := kadm.NewClient(c.prod)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	offs, err := adm.FetchOffsets(ctx, "wallet")
	if err == nil {
		offs.Each(func(o kadm.OffsetResponse) {
			if o.Topic == "events.pay" && o.At > 0 {
				t.Fatalf("offset %d was committed although park failed", o.At)
			}
		})
	}
	_ = c.Close()

	// Once the consumer restarts with a working handler, the event is still there.
	c2, err := Open(context.Background(), target, cfg, "wallet", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	var handled atomic.Int32
	c2.Subscribe("events.pay", func(ctx context.Context, ev *Event) error {
		handled.Add(1)
		return nil
	})
	if err := c2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "redelivery after restart", func() bool { return handled.Load() == 1 })
}

func TestCloseCancelsAndReleasesStuckHandler(t *testing.T) {
	zlogtest.Discard(t)
	oldStop, oldAbort := stopGrace, abortGrace
	stopGrace, abortGrace = 150*time.Millisecond, 150*time.Millisecond
	t.Cleanup(func() { stopGrace, abortGrace = oldStop, oldAbort })

	cl, err := kfake.NewCluster(kfake.SeedTopics(1, "events.slow", "events.slow.dlq"), kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c, err := Open(context.Background(), Target{Brokers: cl.ListenAddrs()}, Config{Enabled: true}, "slow", "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var hasDeadline atomic.Bool
	var stopCause atomic.Value
	c.Subscribe("events.slow", func(ctx context.Context, ev *Event) error {
		_, ok := ctx.Deadline()
		hasDeadline.Store(ok)
		close(started)
		<-ctx.Done()
		stopCause.Store(context.Cause(ctx))
		<-release // even a handler that ignores cancellation cannot hang Close
		return ctx.Err()
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(context.Background(), "events.slow", "1", "slow.made", map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "handler start", func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})

	done := make(chan struct{})
	begin := time.Now()
	go func() { _ = c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung on a handler that did not return")
	}
	if !hasDeadline.Load() {
		t.Fatal("handler ctx had no deadline")
	}
	if cause, _ := stopCause.Load().(error); !errors.Is(cause, ErrStopping) {
		t.Fatalf("handler ctx cause = %v, want ErrStopping", cause)
	}
	if took := time.Since(begin); took > 5*time.Second {
		t.Fatalf("Close took %s", took)
	}
}

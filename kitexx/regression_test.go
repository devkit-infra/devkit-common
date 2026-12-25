package kitexx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/client/genericclient"
	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/server"
	"github.com/cloudwego/kitex/server/genericserver"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"
	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/httpx"
	"github.com/devkit-infra/devkit-common/kafkax"
	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/redisx"
	"github.com/devkit-infra/devkit-common/zlog"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func resetShutdownHooks(t *testing.T) {
	t.Helper()
	hooksMu.Lock()
	hooks = nil
	hooksMu.Unlock()
	t.Cleanup(func() {
		hooksMu.Lock()
		hooks = nil
		hooksMu.Unlock()
	})
}

func TestStagedShutdownOrderAndHookTimeout(t *testing.T) {
	zlogtest.Discard(t)
	resetShutdownHooks(t)

	srv := miniredis.RunT(t)
	kc, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()

	var cfg Config
	cfg.Service.Name = "ser-payment"
	cfg.RegistryDisabled = true
	cfg.Redis = redisx.Config{Enabled: true, Addr: srv.Addr()}
	cfg.Kafka = kafkax.Config{Enabled: true, Brokers: kc.ListenAddrs()}
	rt := &Runtime{Config: cfg, DB: &gorm.DB{}}

	var mu sync.Mutex
	var executed []string
	rec := func(name string, fn func() error) func() error {
		return func() error {
			mu.Lock()
			executed = append(executed, name)
			mu.Unlock()
			if fn != nil {
				return fn()
			}
			return nil
		}
	}

	OnShutdownStage(StageInfra, "tracing flush", rec("tracing flush", nil))
	OnShutdownStage(StageInfra, "mysql close", rec("mysql close", nil))
	if err := rt.openRedis(); err != nil {
		t.Fatal(err)
	}
	rt.openDelay()
	if err := rt.openID(); err != nil {
		t.Fatal(err)
	}
	if err := rt.openKafka(); err != nil {
		t.Fatal(err)
	}
	OnShutdownStage(StageIngress, "callback listener", rec("callback listener", nil))
	OnShutdown("nats", rec("nats", nil))

	// Wrap registered hooks so we record the exact order RunShutdownHooks executes them.
	hooksMu.Lock()
	for i := range hooks {
		h := hooks[i]
		if h.name != "tracing flush" && h.name != "mysql close" && h.name != "callback listener" && h.name != "nats" {
			orig := h.fn
			name := h.name
			hooks[i].fn = rec(name, orig)
		}
	}
	hooksMu.Unlock()

	RunShutdownHooks()

	idxOf := func(name string) int {
		i := slices.Index(executed, name)
		if i < 0 {
			t.Fatalf("hook %q did not run; order=%v", name, executed)
		}
		return i
	}
	if idxOf("callback listener") > idxOf("kafka consumers stop") {
		t.Fatalf("ingress must stop before workers: %v", executed)
	}
	for _, w := range []string{"kafka consumers stop", "outbox relay stop", "delayed tasks stop"} {
		if idxOf(w) > idxOf("nats") {
			t.Fatalf("worker %q stopped after service hook: %v", w, executed)
		}
	}
	for _, infra := range []string{"kafka close", "id lease release", "redis close", "mysql close", "tracing flush"} {
		if idxOf("nats") > idxOf(infra) {
			t.Fatalf("service hook ran after infra %q: %v", infra, executed)
		}
	}
	if idxOf("id lease release") > idxOf("redis close") {
		t.Fatalf("id lease must release before redis closes: %v", executed)
	}
	if idxOf("tracing flush") != len(executed)-1 {
		t.Fatalf("tracing flush must run last: %v", executed)
	}

	// A hung hook must not block subsequent hooks past its timeout budget.
	oldPer, oldTot := shutdownHookTimeout, shutdownTotalBudget
	shutdownHookTimeout, shutdownTotalBudget = 40*time.Millisecond, 200*time.Millisecond
	defer func() {
		shutdownHookTimeout, shutdownTotalBudget = oldPer, oldTot
	}()

	var afterRan atomic.Bool
	block := make(chan struct{})
	defer close(block)
	OnShutdownStage(StageInfra, "after-hung", func() error {
		afterRan.Store(true)
		return nil
	})
	OnShutdown("hung-service-hook", func() error {
		<-block
		return nil
	})
	start := time.Now()
	RunShutdownHooks()
	if time.Since(start) > time.Second || !afterRan.Load() {
		t.Fatalf("hung hook blocked teardown: took=%s afterRan=%v", time.Since(start), afterRan.Load())
	}
}

func TestShutdownStopsConsumersBeforeServiceHooks(t *testing.T) {
	zlogtest.Discard(t)
	resetShutdownHooks(t)

	kc, err := kfake.NewCluster(kfake.SeedTopics(1, "events.wallet", "events.wallet.dlq"), kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()

	var cfg Config
	cfg.Service.Name = "ser-x"
	cfg.RegistryDisabled = true
	cfg.Kafka = kafkax.Config{Enabled: true, Brokers: kc.ListenAddrs()}
	rt := &Runtime{Config: cfg}
	if err := rt.openKafka(); err != nil {
		t.Fatal(err)
	}

	var closed atomic.Bool
	var calls atomic.Int32
	rt.Kafka.Subscribe("events.wallet", func(ctx context.Context, ev *kafkax.Event) error {
		calls.Add(1)
		if closed.Load() {
			return errors.New("nats: connection closed")
		}
		return nil
	})
	OnShutdown("nats", func() error {
		closed.Store(true)
		time.Sleep(300 * time.Millisecond)
		return nil
	})

	if err := rt.Kafka.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := rt.Kafka.Publish(context.Background(), "events.wallet", "1", "credited", map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); calls.Load() < 1 && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	if calls.Load() != 1 {
		t.Fatal("first event was not consumed")
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = rt.Kafka.Publish(context.Background(), "events.wallet", "2", "credited", map[string]int{"n": 2})
	}()
	RunShutdownHooks()

	cl, err := kgo.NewClient(kgo.SeedBrokers(kc.ListenAddrs()...), kgo.ConsumeTopics("events.wallet.dlq"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	parked := 0
	cl.PollFetches(ctx).EachRecord(func(*kgo.Record) { parked++ })
	if parked != 0 {
		t.Fatalf("shutdown parked %d event(s) in DLQ because service resources closed before consumers stopped", parked)
	}
}

func TestNewRuntimeRollsBackLeasesOnMidInitError(t *testing.T) {
	resetShutdownHooks(t)
	t.Setenv("APP_ENV", "local")
	srv := miniredis.RunT(t)

	var cfg Config
	cfg.Service.Name = "ser-leak"
	cfg.RegistryDisabled = true
	cfg.Log.Output = &bytes.Buffer{}
	cfg.Redis = redisx.Config{Enabled: true, Addr: srv.Addr()}
	cfg.Providers = map[string]httpx.Provider{"ext": {BaseURL: "://bad-url"}}

	if _, err := NewRuntime(cfg); err == nil {
		t.Fatal("expected provider config failure")
	}
	if srv.Exists("idx:ser-leak:0") {
		t.Fatalf("failed NewRuntime leaked active instance lease: %v", srv.Keys())
	}
}

func TestDepsGateColdStartCycleAndContextCancel(t *testing.T) {
	zlogtest.Discard(t)
	oldZero := depsGateZeroInstanceWait
	depsGateZeroInstanceWait = 50 * time.Millisecond
	defer func() { depsGateZeroInstanceWait = oldZero }()

	a, _ := ParseIDLDeps("self ser-a 3\ndep ser-b 5\n")
	b, _ := ParseIDLDeps("self ser-b 5\ndep ser-a 3\n")

	var mu sync.Mutex
	registered := map[string][]nacosx.Instance{}
	lookup := func(name string) ([]nacosx.Instance, error) {
		mu.Lock()
		defer mu.Unlock()
		return registered[name], nil
	}
	start := func(d IDLDeps, addr string) <-chan error {
		done := make(chan error, 1)
		go func() {
			err := waitIDLDeps(d, lookup, 500*time.Millisecond, 5*time.Millisecond)
			if err == nil {
				mu.Lock()
				registered[d.Self] = []nacosx.Instance{{Addr: addr, Weight: 10, Healthy: true, Enabled: true, Metadata: d.Metadata()}}
				mu.Unlock()
			}
			done <- err
		}()
		return done
	}
	da, db := start(a, "10.0.0.1:8888"), start(b, "10.0.0.2:8888")
	if err := <-da; err != nil {
		t.Fatalf("ser-a cold-start gate deadlocked: %v", err)
	}
	if err := <-db; err != nil {
		t.Fatalf("ser-b cold-start gate deadlocked: %v", err)
	}

	// An existing instance at an older generation must still be waited for (not bypassed as cold start).
	c, _ := ParseIDLDeps("self ser-c 1\ndep ser-d 5\n")
	oldLookup := func(string) ([]nacosx.Instance, error) {
		return []nacosx.Instance{instAt("10.0.0.9:8888", map[string]string{MetaIDLGen: "4"})}, nil
	}
	if err := waitIDLDeps(c, oldLookup, 120*time.Millisecond, 5*time.Millisecond); err == nil || !strings.Contains(err.Error(), "generation 4") {
		t.Fatalf("old generation must not open as cold start: %v", err)
	}

	// Context cancellation (SIGTERM during gate wait) aborts immediately.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	if err := waitIDLDepsContext(ctx, c, oldLookup, 10*time.Second, 50*time.Millisecond); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}

type listResult struct{ Success []*transferResp }

func (r *listResult) GetResult() any { return r.Success }

type voidResult struct{}

func (r *voidResult) GetResult() any { return nil }

func TestIdempotencyOutageRecoveryPayloadCheckAndResultShapes(t *testing.T) {
	zlogtest.Discard(t)

	newRT := func(t *testing.T) (*Runtime, *miniredis.Miniredis) {
		t.Helper()
		srv := miniredis.RunT(t)
		cli, err := redisx.Open(context.Background(), redisx.Target{Addr: srv.Addr()}, redisx.Config{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cli.Close() })
		rt := &Runtime{Redis: cli}
		rt.Config.Service.Name = "wallet"
		return rt, srv
	}

	// 1. Handler fails while Redis is down; once Redis recovers, retry runs again.
	t.Run("handler error during redis blip", func(t *testing.T) {
		rt, mr := newRT(t)
		runs := 0
		ep := rt.Idempotency()(func(ctx context.Context, req, resp any) error {
			runs++
			if runs == 1 {
				mr.SetError("ERR simulated outage")
				return errors.New("db failed")
			}
			resp.(*transferResult).Success = &transferResp{TxID: "tx"}
			return nil
		})
		call := func() (int32, error) {
			ctx := withRPCInfo(context.Background(), "wallet", "Transfer", "gateway")
			err := ep(ctx, &transferArgs{Req: &transferReq{RequestId: "r-down", Amount: 5}}, &transferResult{})
			return bizOf(ctx, err), err
		}
		if _, err := call(); err == nil {
			t.Fatal("first call must fail")
		}
		mr.SetError("")
		if code, err := call(); err != nil || code != 0 || runs != 2 {
			t.Fatalf("retry after outage: code=%d err=%v runs=%d", code, err, runs)
		}
	})

	// 2. Store fails after handler succeeds: claim is not locked at 1002 for 24h.
	t.Run("store fails after handler success", func(t *testing.T) {
		rt, mr := newRT(t)
		runs := 0
		ep := rt.Idempotency()(func(ctx context.Context, req, resp any) error {
			runs++
			resp.(*transferResult).Success = &transferResp{TxID: "tx-1"}
			if runs == 1 {
				mr.SetError("ERR simulated outage")
			}
			return nil
		})
		call := func() (int32, *transferResult, error) {
			ctx := withRPCInfo(context.Background(), "wallet", "Transfer", "gateway")
			res := &transferResult{}
			err := ep(ctx, &transferArgs{Req: &transferReq{RequestId: "r-store", Amount: 5}}, res)
			return bizOf(ctx, err), res, err
		}
		if code, res, err := call(); err != nil || code != 0 || res.Success == nil {
			t.Fatalf("first call: code=%d err=%v", code, err)
		}
		mr.SetError("")
		if code, _, err := call(); err != nil || code == CodeRequestInProgress || runs != 2 {
			t.Fatalf("retry must not stay 1002 in-progress: code=%d err=%v runs=%d", code, err, runs)
		}
	})

	// 3. Different unauthenticated callers have distinct key spaces; same caller with different payload is refused (1001).
	t.Run("caller scoping and payload fingerprint", func(t *testing.T) {
		rt, _ := newRT(t)
		var amounts []int64
		ep := rt.Idempotency()(func(ctx context.Context, req, resp any) error {
			a := req.(*transferArgs).Req.Amount
			amounts = append(amounts, a)
			resp.(*transferResult).Success = &transferResp{TxID: fmt.Sprintf("moved-%d", a)}
			return nil
		})
		call := func(from string, amount int64) (*transferResult, int32) {
			ctx := withRPCInfo(context.Background(), "wallet", "Transfer", from)
			res := &transferResult{}
			err := ep(ctx, &transferArgs{Req: &transferReq{RequestId: "event:E1", Amount: amount}}, res)
			return res, bizOf(ctx, err)
		}
		if _, code := call("ser-bonus", 100); code != 0 {
			t.Fatalf("ser-bonus: %d", code)
		}
		if _, code := call("ser-commission", 999); code != 0 || len(amounts) != 2 {
			t.Fatalf("ser-commission must run independently: code=%d amounts=%v", code, amounts)
		}
		// Same caller ("ser-bonus"), same request_id ("event:E1"), different amount (999) -> 1001 CodeBadParam!
		if _, code := call("ser-bonus", 999); code != CodeBadParam {
			t.Fatalf("same caller + same request_id + different payload: want %d, got %d", CodeBadParam, code)
		}
	})

	// 4. Key collision freedom & max length check.
	t.Run("key separation and length cap", func(t *testing.T) {
		ctx := withRPCInfo(context.Background(), "wallet", "Transfer", "gateway")
		member := idempotencyKey(WithIdentity(ctx, authx.Identity{UID: 42, Realm: authx.RealmMember}), "wallet", "abc")
		admin := idempotencyKey(WithIdentity(ctx, authx.Identity{UID: 42, Realm: authx.RealmAdmin}), "wallet", "abc")
		anonymous := idempotencyKey(ctx, "wallet", "abc:u42")
		if member == anonymous || member == admin || admin == anonymous {
			t.Fatalf("key collision: member=%s admin=%s anon=%s", member, admin, anonymous)
		}
		rt, _ := newRT(t)
		ep := rt.Idempotency()(func(context.Context, any, any) error { return nil })
		longID := strings.Repeat("x", MaxRequestIDBytes+1)
		c := withRPCInfo(context.Background(), "wallet", "Transfer", "gateway")
		if err := ep(c, &transferArgs{Req: &transferReq{RequestId: longID}}, &transferResult{}); bizOf(c, err) != CodeBadParam {
			t.Fatalf("oversized request_id must return %d, got %d", CodeBadParam, bizOf(c, err))
		}
	})

	// 5. Non-pointer result shapes (slice and void).
	t.Run("slice and void results", func(t *testing.T) {
		rt, _ := newRT(t)
		for name, mk := range map[string]func() any{
			"list": func() any { return &listResult{} },
			"void": func() any { return &voidResult{} },
		} {
			runs := 0
			ep := rt.Idempotency()(func(ctx context.Context, req, resp any) error {
				runs++
				if l, ok := resp.(*listResult); ok {
					l.Success = []*transferResp{{TxID: "a"}}
				}
				return nil
			})
			call := func() (any, int32) {
				ctx := withRPCInfo(context.Background(), "wallet", "Transfer", "gateway")
				res := mk()
				err := ep(ctx, &transferArgs{Req: &transferReq{RequestId: "r-" + name}}, res)
				return res, bizOf(ctx, err)
			}
			_, first := call()
			secondRes, second := call()
			if first != 0 || second != 0 || runs != 1 {
				t.Fatalf("%s: first=%d second=%d runs=%d", name, first, second, runs)
			}
			if name == "list" && (len(secondRes.(*listResult).Success) != 1 || secondRes.(*listResult).Success[0].TxID != "a") {
				t.Fatalf("replayed list result: %+v", secondRes)
			}
		}
	})
}

func TestJWKSRefreshDoesNotBlockRequestsAndDefaultsToPodNamespace(t *testing.T) {
	zlogtest.Discard(t)
	var slow atomic.Bool
	release := make(chan struct{})
	defer close(release)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if slow.Load() {
			select {
			case <-time.After(1500 * time.Millisecond):
			case <-release:
			}
		}
		_, _ = w.Write([]byte(`{"keys":[{"kty":"RSA","kid":"k1","n":"AQAB","e":"AQAB"}]}`))
	}))
	defer srv.Close()

	keys, err := newJWKS(srv.URL, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.fetch(); err != nil {
		t.Fatal(err)
	}
	// Mark cached snapshot stale so the next request triggers a refresh.
	cur := keys.snap.Load()
	keys.snap.Store(&jwksSnapshot{keys: cur.keys, fetched: time.Now().Add(-11 * time.Minute)})
	keys.lastTryNs.Store(time.Now().Add(-time.Minute).UnixNano())
	slow.Store(true)

	const requests = 50
	var wg sync.WaitGroup
	var blocked atomic.Int32
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			if _, err := keys.key("k1"); err != nil {
				t.Error(err)
			}
			if time.Since(start) > 200*time.Millisecond {
				blocked.Add(1)
			}
		}()
	}
	wg.Wait()
	if blocked.Load() != 0 {
		t.Fatalf("%d of %d concurrent requests blocked on JWKS refresh", blocked.Load(), requests)
	}

	// POD_NAMESPACE default includes both base and -provider namespaces.
	t.Setenv("SERVICE_IDENTITY_NAMESPACES", "")
	t.Setenv(PodNamespaceEnv, "shop-prod-provider")
	ns, src := (ServiceIdentityConfig{}).namespaces()
	if src != PodNamespaceEnv || !ns["shop-prod"] || !ns["shop-prod-provider"] || len(ns) != 2 {
		t.Fatalf("pod namespace default: %v (from %q)", ns, src)
	}
}

type duplicateKeyHandler struct{ secret string }

func (h *duplicateKeyHandler) GenericCall(context.Context, string, any) (any, error) {
	dbErr := &gomysql.MySQLError{
		Number:   1062,
		SQLState: [5]byte{'2', '3', '0', '0', '0'},
		Message:  "Duplicate entry '" + h.secret + "' for key 'member.uk_phone_seed'",
	}
	return nil, fmt.Errorf("create member: %w", dbErr)
}

func TestDBErrorValuesMaskedAcrossLogsSpansAndWire(t *testing.T) {
	const secret = "13800138000-SEED-JBSWY3DPEHPK3PXP"
	rec := recordSpans(t)
	logs := zlogtest.Capture(t)
	old := klog.DefaultLogger()
	bridgeKlog(zlog.Default())
	t.Cleanup(func() { klog.SetLogger(old) })

	const svc = "member-mask"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	svr := genericserver.NewServer(&duplicateKeyHandler{secret: secret}, answerGeneric(t),
		server.WithListener(ln),
		server.WithServerBasicInfo(&rpcinfo.EndpointBasicInfo{ServiceName: svc}),
		server.WithMiddleware(ServerTracing()),
		server.WithMiddleware(ServerMetrics()),
		server.WithMiddleware(LoggingMiddleware()),
		server.WithMetaHandler(transmeta.ServerTTHeaderHandler),
		server.WithExitWaitTime(100*time.Millisecond))
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = svr.Run() }()
	t.Cleanup(func() { _ = svr.Stop(); <-stopped })

	var cfg Config
	cfg.RegistryDisabled = true
	cfg.Service.Name = "gateway"
	opts, err := ClientOptions(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cli, err := genericclient.NewClient(svc, answerGeneric(t), append(opts, client.WithHostPorts(ln.Addr().String()))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	_, callErr := cli.GenericCall(context.Background(), "Answer", `{"what":"x"}`)
	time.Sleep(150 * time.Millisecond)

	if callErr == nil {
		t.Fatal("expected RPC error")
	}
	if strings.Contains(callErr.Error(), secret) {
		t.Errorf("calling service received unmasked bound value: %v", callErr)
	}
	if strings.Contains(logs.String(), secret) {
		t.Errorf("log records contain unmasked bound value:\n%s", logs)
	}
	for _, s := range rec.Ended() {
		if strings.Contains(s.Status().Description, secret) {
			t.Errorf("span %q status contains unmasked bound value: %s", s.Name(), s.Status().Description)
		}
		for _, ev := range s.Events() {
			for _, a := range ev.Attributes {
				if strings.Contains(a.Value.Emit(), secret) {
					t.Errorf("span %q event %s attribute %s contains unmasked bound value", s.Name(), ev.Name, a.Key)
				}
			}
		}
	}
}

func TestConfigProtectionsWeightsAndTakeoverGuards(t *testing.T) {
	zlogtest.Discard(t)

	// H11-1: empty allow entries rejected by Validate and never match unnamed callers.
	badCallers := CallersConfig{Rules: []CallerRule{{Methods: []string{"Transfer"}, Allow: []string{""}}}}
	if err := badCallers.Validate(); err == nil {
		t.Fatal("empty caller in allow must fail Validate")
	}
	ctx := callerCtx("", "Transfer")
	_ = Callers("wallet", badCallers)(func(context.Context, any, any) error { return nil })(ctx, nil, nil)
	if busyCode(ctx) != CodeForbidden {
		t.Fatalf("unnamed caller matched empty allow entry: code=%d", busyCode(ctx))
	}

	// H11-2: empty rate string keeps 600/m default instead of turning rate limiting off.
	var g GuardConfig
	if err := yaml.Unmarshal([]byte("rate:\n  per_ip: \"\"\n"), &g); err != nil {
		t.Fatal(err)
	}
	if r := g.PerIP(); r.Off() || r.N != 600 || r.Window != time.Minute {
		t.Fatalf("empty per_ip disabled default rate limit: %+v", r)
	}
	if err := yaml.Unmarshal([]byte("rate:\n  per_ip: \"off\"\n"), &g); err != nil {
		t.Fatal(err)
	}
	if !g.PerIP().Off() {
		t.Fatalf("explicit off must disable rate limit: %+v", g.PerIP())
	}

	// H23-2: sub-1 and fractional positive Nacos weights are preserved instead of truncated to 0.
	naming := &fakeNaming{instances: []model.Instance{
		{Ip: "10.0.0.7", Port: 8888, Weight: 0.5, Healthy: true, Enable: true},
		{Ip: "10.0.0.8", Port: 8888, Weight: 10, Healthy: true, Enable: true},
	}}
	cli := nacosx.NewFrom(nacosx.Config{Addrs: []string{"n1:8848"}}, naming, nil)
	res := newNacosResolver(cli, nil, nil, nacosx.Config{})
	got, err := res.Resolve(context.Background(), "pay")
	if err != nil || len(got.Instances) != 2 {
		t.Fatalf("resolve sub-1 weights: %+v %v", got, err)
	}
	if got.Instances[0].Weight() <= 0 || got.Instances[1].Weight() != 20*got.Instances[0].Weight() {
		t.Fatalf("weights not scaled proportionally: %d vs %d", got.Instances[0].Weight(), got.Instances[1].Weight())
	}

	// H41-5 & A8: loopbackListenAddr forces non-loopback listen addresses to 127.0.0.1,
	// and a takeover marker for a different service name fails Bootstrap.
	for in, want := range map[string]string{
		"":               "127.0.0.1:8888",
		"8888":           "127.0.0.1:8888",
		":8888":          "127.0.0.1:8888",
		"0.0.0.0:9000":   "127.0.0.1:9000",
		"127.0.0.1:9000": "127.0.0.1:9000",
		"[::1]:9000":     "[::1]:9000",
	} {
		if out := loopbackListenAddr(in, "8888"); out != want {
			t.Errorf("loopbackListenAddr(%q) = %q, want %q", in, out, want)
		}
	}

	marker := &config.TakeoverMarker{
		Version: 1,
		Service: "ser-other",
		Env:     "dev",
		Tag:     "alice",
		Path:    "/w/ser-other/.devkit/takeover.json",
	}
	var loaded Config
	loaded.Service.Name = "ser-mine"
	if err := applyTakeoverMarker(&loaded, marker); err == nil || !strings.Contains(err.Error(), "ser-other") {
		t.Fatalf("mismatched takeover marker must fail start, got: %v", err)
	}

	// Matching marker rewrites service.addr and callbacks.addr to loopback and disables registration & metrics.
	loaded.Service.Name = "ser-other"
	loaded.Service.Addr = "8888"
	loaded.Metrics.Enabled = true
	loaded.Callbacks.Enabled = true
	loaded.Callbacks.Addr = "8081"
	if err := applyTakeoverMarker(&loaded, marker); err != nil {
		t.Fatalf("matching takeover marker: %v", err)
	}
	if loaded.Service.Addr != "127.0.0.1:8888" || loaded.Callbacks.Addr != "127.0.0.1:8081" || loaded.Nacos.Registers() || loaded.Metrics.Enabled {
		t.Fatalf("takeover adjustments not applied: service=%q callbacks=%q reg=%v metrics=%v",
			loaded.Service.Addr, loaded.Callbacks.Addr, loaded.Nacos.Registers(), loaded.Metrics.Enabled)
	}

	// A5: TrustPrivateProxies=false disables default RFC1918 trust.
	off := false
	nets, err := (ClientConfig{TrustPrivateProxies: &off, TrustedProxies: []string{"10.99.0.1"}}).Trusted()
	if err != nil || len(nets) != 1 || !nets[0].Contains(net.ParseIP("10.99.0.1")) || nets[0].Contains(net.ParseIP("192.168.1.1")) {
		t.Fatalf("TrustPrivateProxies=false: %v %v", nets, err)
	}
}

type stubKitexServer struct {
	server.Server
	ran func() error
}

func (s *stubKitexServer) GetServiceInfos() map[string]*serviceinfo.ServiceInfo { return nil }
func (s *stubKitexServer) Run() error                                           { return s.ran() }
func (s *stubKitexServer) Stop() error                                          { return nil }

func TestRuntimeRunStartsServerAndRunsStartersAndShutdown(t *testing.T) {
	resetShutdownHooks(t)
	zlogtest.Discard(t)
	t.Setenv("APP_ENV", "local")

	var cfg Config
	cfg.Service.Name = "ser-run"
	cfg.Service.Addr = "127.0.0.1:0"
	cfg.RegistryDisabled = true
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}

	var order []string
	rt.OnStart("worker", func() error {
		order = append(order, "start")
		return nil
	})
	OnShutdown("cleanup", func() error {
		order = append(order, "shutdown")
		return nil
	})
	svr := &stubKitexServer{ran: func() error {
		order = append(order, "serve")
		return nil
	}}
	if err := rt.Run(svr); err != nil {
		t.Fatalf("rt.Run failed: %v", err)
	}
	if !slices.Equal(order, []string{"start", "serve", "shutdown"}) {
		t.Fatalf("unexpected lifecycle order: %v", order)
	}
}

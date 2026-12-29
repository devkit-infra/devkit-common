package hertzx

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/kafkax"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

const parameterizedSpec = `openapi: 3.0.3
paths:
  /v1/ai/accounts/{id}:
    delete:
      summary: 删除账号
      x-permission: ai.account.delete
      x-rate-limit: 1/m
      security:
        - bearerAuth: []
    put:
      summary: 更新账号
      x-permission: ai.account.manage
      x-max-body: 2k
      security:
        - bearerAuth: []
  /v1/ai/accounts/remove:
    post:
      summary: 删除账号
      x-permission: ai.account.delete
      x-rate-limit: 1/m
      security:
        - bearerAuth: []
  /v1/ai/share/{code}:
    get:
      summary: 公开分享
      security: []
`

func countMetricSeries(t *testing.T, name string) int {
	t.Helper()
	mfs, err := metricsx.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			return len(mf.GetMetric())
		}
	}
	return 0
}

func TestMethodLabelBoundedAndUnmatchedSpanNormalized(t *testing.T) {
	rec := recordSpans(t)
	zlogtest.Discard(t)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()

	h := server.New(server.WithHostPorts(addr), server.WithDisablePrintRoute(true))
	var cfg kitexx.GuardConfig
	cfg.Rate.PerIP, _ = kitexx.ParseRate("5/m")
	h.Use(Tracing(), Metrics(), RequestLog(), Recovery(), Guard(h, cfg, nil, "api"))
	h.GET("/ping", func(_ context.Context, c *app.RequestContext) { c.String(200, "pong") })

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.Run()
	}()
	t.Cleanup(func() {
		_ = h.Shutdown(context.Background())
		<-done
	})
	for i := 0; i < 100; i++ {
		if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			c.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	before := countMetricSeries(t, "http_server_requests_total")
	long := strings.Repeat("A", 8192)
	for i := 0; i < 30; i++ {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(conn, "%s%d /random-%d HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n", long, i, i)
		_, _ = bufio.NewReader(conn).ReadString('\n')
		conn.Close()
	}
	after := countMetricSeries(t, "http_server_requests_total")
	// At most 2 new series ("other"+"unmatched" with 404 and 429), never 30.
	if added := after - before; added > 3 {
		t.Fatalf("arbitrary HTTP methods created %d metric series (before=%d after=%d)", added, before, after)
	}
	for _, sp := range rec.Ended() {
		if strings.Contains(sp.Name(), "/random-") || strings.Contains(sp.Name(), "AAAA") {
			t.Fatalf("unmatched span name leaked raw method or path: %q", sp.Name())
		}
	}
}

func TestParameterizedRoutesEnforcePermissionRateLimitBodyAndPublic(t *testing.T) {
	zlogtest.Discard(t)

	// 1. @perm, @limit, @maxbody, and audit on /v1/ai/accounts/:id
	var heldPoints []string
	h := server.New(server.WithDisablePrintRoute(true))
	SetSpec(h, []byte(parameterizedSpec))
	h.Use(Guard(h, kitexx.GuardConfig{MaxBodyBytes: 128}, nil, "api"))
	h.Use(func(ctx context.Context, c *app.RequestContext) {
		c.Next(kitexx.WithIdentity(ctx, authx.Identity{Realm: authx.RealmAdmin, UID: 7, SID: "s"}))
	})
	var mu sync.Mutex
	var entries []AuditEntry
	Audit(h, []byte(parameterizedSpec), func(_ context.Context, e AuditEntry) {
		mu.Lock()
		entries = append(entries, e)
		mu.Unlock()
	})
	permCache, err := RequirePermission(h, func(context.Context, authx.Identity) ([]string, error) {
		return heldPoints, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	deleted := 0
	h.DELETE("/v1/ai/accounts/:id", func(_ context.Context, c *app.RequestContext) { deleted++; OK(c, nil) })
	h.PUT("/v1/ai/accounts/:id", func(_ context.Context, c *app.RequestContext) { OK(c, nil) })

	heldPoints = []string{"ai.account.view"}
	w1 := ut.PerformRequest(h.Engine, "DELETE", "/v1/ai/accounts/5", nil)
	if w1.Code != 403 || deleted != 0 {
		t.Fatalf("parameterized route bypassed @perm: status=%d deleted=%d body=%s", w1.Code, deleted, w1.Body.String())
	}
	mu.Lock()
	if len(entries) != 1 || entries[0].Status != 403 || entries[0].Path != "/v1/ai/accounts/5" {
		t.Fatalf("refused parameterized route was not audited: %+v", entries)
	}
	mu.Unlock()

	// Route x-rate-limit: 1/m shares one bucket across /5 and /6 -> second call is 429 before RequirePermission.
	w2 := ut.PerformRequest(h.Engine, "DELETE", "/v1/ai/accounts/6", nil)
	if w2.Code != 429 {
		t.Fatalf("parameterized route bypassed @limit 1/m across params: status=%d body=%s", w2.Code, w2.Body.String())
	}

	// Parameterized @maxbody 2k overrides default 128B on PUT /v1/ai/accounts/:id.
	heldPoints = []string{"ai.account.manage"}
	permCache.InvalidateAll()
	body500 := strings.Repeat("a", 500)
	wPut := ut.PerformRequest(h.Engine, "PUT", "/v1/ai/accounts/9",
		&ut.Body{Body: strings.NewReader(body500), Len: len(body500)},
		ut.Header{Key: "X-Forwarded-For", Value: "10.0.0.99"})
	if wPut.Code != 200 {
		t.Fatalf("parameterized @maxbody 2k rejected 500B body: status=%d body=%s", wPut.Code, wPut.Body.String())
	}

	// 2. @public on GET /v1/ai/share/:code is accessible without a token.
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer rdb.Close()
	ver, err := authx.NewVerifier(authx.Config{Enabled: true, Issuer: "shop", Secret: "0123456789abcdef0123456789abcdef", Realm: authx.RealmMember}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	hp := server.New(server.WithDisablePrintRoute(true))
	RequireLogin(hp, ver, []byte(parameterizedSpec))
	hp.GET("/v1/ai/share/:code", func(_ context.Context, c *app.RequestContext) { OK(c, nil) })
	if wp := ut.PerformRequest(hp.Engine, "GET", "/v1/ai/share/abc", nil); wp.Code != 200 {
		t.Fatalf("@public parameterized route returned %d: %s", wp.Code, wp.Body.String())
	}
}

func TestRequireLoginAnswers503OnSessionStoreOutage(t *testing.T) {
	logs := zlogtest.Capture(t)
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})
	defer rdb.Close()

	cfg := authx.Config{Enabled: true, Issuer: "shop", Secret: "0123456789abcdef0123456789abcdef", Realm: authx.RealmMember}
	iss, _ := authx.NewIssuer(cfg, rdb)
	ver, _ := authx.NewVerifier(cfg, rdb)

	h := server.New(server.WithDisablePrintRoute(true))
	h.Use(RequestLog(), Recovery())
	RequireLogin(h, ver, []byte(spec))
	h.POST("/v1/member/getProfile", func(_ context.Context, c *app.RequestContext) { OK(c, nil) })

	tk, err := iss.Login(context.Background(), authx.RealmMember, 42)
	if err != nil {
		t.Fatal(err)
	}
	auth := ut.Header{Key: "Authorization", Value: "Bearer " + tk.AccessToken}
	if w := ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil, auth); w.Code != 200 {
		t.Fatalf("healthy redis: %d", w.Code)
	}

	srv.SetError("LOADING Redis is loading the dataset in memory")
	w := ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil, auth)
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"code":5001`) {
		t.Fatalf("redis outage must answer 503 / 5001 (not 401 / 1004): status=%d body=%s", w.Code, w.Body.String())
	}
	if !logs.Has("ERROR", "verify session") {
		t.Fatalf("expected ERROR log on session store failure:\n%s", logs)
	}
}

func TestGuardHungRedisFastFallbackBoundedLocalMapAndIPv6Prefix(t *testing.T) {
	zlogtest.Discard(t)

	// 1. Hung Redis falls back within ~150ms and skips Redis during cooldown.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}(c)
		}
	}()
	rdb := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), DialTimeout: 5 * time.Second})
	defer rdb.Close()
	g := &guard{service: "api", rdb: rdb, local: map[string]*window{}}
	r, _ := kitexx.ParseRate("600/m")

	start := time.Now()
	g.over(context.Background(), "ip:203.0.113.9", r)
	firstDur := time.Since(start)
	if firstDur > time.Second {
		t.Fatalf("hung Redis stalled limiter for %s", firstDur)
	}
	start2 := time.Now()
	g.over(context.Background(), "ip:203.0.113.9", r)
	if secondDur := time.Since(start2); secondDur > 20*time.Millisecond {
		t.Fatalf("cooldown did not skip hung Redis: %s", secondDur)
	}

	// 2. Local limiter remains O(1) and hard-bounded across 30,000 distinct keys.
	g2 := &guard{service: "api", local: map[string]*window{}}
	t0 := time.Now()
	for i := 0; i < 30000; i++ {
		g2.over(context.Background(), "ip:k-"+strconv.Itoa(i), r)
	}
	if elapsed := time.Since(t0); elapsed > 500*time.Millisecond {
		t.Fatalf("30000 distinct keys took %s (expected O(1) rotation)", elapsed)
	}
	if len(g2.local) > localLimiterMaxKeys || len(g2.prev) > localLimiterMaxKeys {
		t.Fatalf("local maps exceeded cap: cur=%d prev=%d", len(g2.local), len(g2.prev))
	}

	// 3. IPv6 addresses in the same /64 share one rate-limit bucket.
	var gcfg kitexx.GuardConfig
	gcfg.Rate.PerIP, _ = kitexx.ParseRate("2/m")
	h := newGuarded(t, gcfg, false)
	for i, ip := range []string{"2001:db8:1:2::1", "2001:db8:1:2::2", "2001:db8:1:2::ffff"} {
		w := ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil, ut.Header{Key: "X-Forwarded-For", Value: ip})
		want := 200
		if i == 2 {
			want = 429
		}
		if w.Code != want {
			t.Fatalf("IPv6 /64 call %d (%s): got %d, want %d", i, ip, w.Code, want)
		}
	}
}

func TestOperationRecordedOnPanicAndDrainTimeoutLogged(t *testing.T) {
	// 1. Handler panic still emits a 500 audit entry and re-panics to Recovery.
	zlogtest.Discard(t)
	h := server.New(server.WithDisablePrintRoute(true))
	h.Use(RequestLog(), Recovery())
	var entries []AuditEntry
	Audit(h, []byte(parameterizedSpec), func(_ context.Context, e AuditEntry) { entries = append(entries, e) })
	h.POST("/v1/ai/accounts/remove", func(_ context.Context, _ *app.RequestContext) {
		panic("unexpected nil deref after downstream write")
	})
	w := ut.PerformRequest(h.Engine, "POST", "/v1/ai/accounts/remove", nil)
	if w.Code != 500 || len(entries) != 1 || entries[0].Status != 500 {
		t.Fatalf("panic must answer 500 and emit one 500 entry: status=%d entries=%+v", w.Code, entries)
	}

	// 2. Drain timeout logs a warning when an in-flight request outlives DrainTimeout.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	var cfg Config
	cfg.Service.Name, cfg.Service.Addr, cfg.RegistryDisabled = "gateway", fmt.Sprintf("127.0.0.1:%d", port), true
	cfg.Shutdown.DrainTimeout = config.Duration(200 * time.Millisecond)
	cfg.Log.Output = io.Discard
	rt, err := kitexx.NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	logs := zlogtest.Capture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	srv.GET("/slow", func(_ context.Context, c *app.RequestContext) {
		close(entered)
		<-release
		c.String(200, "done")
	})

	stop, done := make(chan os.Signal, 1), make(chan error, 1)
	go func() { done <- run(srv, cfg, stop) }()
	go func() {
		for i := 0; i < 100; i++ {
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/slow", port))
			if err == nil {
				resp.Body.Close()
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	<-entered
	stop <- syscall.SIGTERM
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !logs.Has("WARN", "requests were still in progress when the drain timeout ended") {
		t.Fatalf("expected drain timeout warning, got:\n%s", logs)
	}
}

func TestRunStartsRuntimeStartersAndConsumersAndDocsUsesServiceKey(t *testing.T) {
	zlogtest.Discard(t)

	kc, err := kfake.NewCluster(kfake.SeedTopics(1, "events.gw", "events.gw.dlq"), kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	var cfg Config
	cfg.Service.Name = "ser-shop-api"
	cfg.Service.Addr = fmt.Sprintf("127.0.0.1:%d", port)
	cfg.RegistryDisabled = true
	cfg.Docs.Enabled = true
	cfg.CORS.Enabled = true
	cfg.CORS.AllowedOrigins = []string{"https://admin.example.com"}
	cfg.Kafka = kafkax.Config{Enabled: true, Brokers: kc.ListenAddrs()}
	cfg.Log.Output = io.Discard

	rt, err := kitexx.NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	zlogtest.Discard(t)

	var starterRan atomic.Bool
	rt.OnStart("custom-starter", func() error {
		starterRan.Store(true)
		return nil
	})
	consumed := make(chan struct{}, 1)
	rt.Kafka.Subscribe("events.gw", func(_ context.Context, _ *kafkax.Event) error {
		select {
		case consumed <- struct{}{}:
		default:
		}
		return nil
	})

	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	ServeDocs(h, rt.Config, []byte("openapi: 3.0.3\ninfo: {title: Shop, version: v1}\npaths: {}\n"))
	h.PUT("/v1/item", func(_ context.Context, c *app.RequestContext) { c.String(200, "ok") })

	// Verify /docs uses service-derived localStorage key instead of hardcoded sportsbook key,
	// and CORS preflight allows PUT / DELETE / PATCH.
	wDocs := ut.PerformRequest(h.Engine, "GET", "/docs", nil)
	if wDocs.Code != 200 || !strings.Contains(wDocs.Body.String(), "ser_shop_api_docs_access_token") || strings.Contains(wDocs.Body.String(), "sportsbook_docs_access_token") {
		t.Fatalf("unexpected /docs token key:\n%s", wDocs.Body.String())
	}
	wPreflight := ut.PerformRequest(h.Engine, "OPTIONS", "/v1/item", nil,
		ut.Header{Key: "Origin", Value: "https://admin.example.com"},
		ut.Header{Key: "Access-Control-Request-Method", Value: "PUT"})
	if allow := wPreflight.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(allow, "PUT") || !strings.Contains(allow, "DELETE") {
		t.Fatalf("CORS preflight did not allow PUT/DELETE: code=%d allow=%q", wPreflight.Code, allow)
	}

	stop, done := make(chan os.Signal, 1), make(chan error, 1)
	go func() { done <- run(h, cfg, stop) }()
	for i := 0; i < 100; i++ {
		if c, err := net.DialTimeout("tcp", cfg.Service.Addr, 50*time.Millisecond); err == nil {
			c.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !starterRan.Load() {
		t.Fatal("hertzx.Run did not execute rt.OnStart starters")
	}
	if err := rt.Kafka.Publish(context.Background(), "events.gw", "k1", "ping", map[string]int{"x": 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-consumed:
	case <-time.After(10 * time.Second):
		t.Fatal("hertzx.Run did not start Kafka consumers")
	}

	stop <- syscall.SIGTERM
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

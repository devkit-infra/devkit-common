package hertzx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/redisx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func hertzSliding(t *testing.T, c *redis.Client, opts redisx.SlidingLimiterOptions, key SlidingLimitKey) (*redisx.SlidingLimiter, app.HandlerFunc) {
	t.Helper()
	if opts.Window == 0 {
		opts.Window = time.Minute
	}
	if opts.Limit == 0 {
		opts.Limit = 2
	}
	l, err := redisx.NewSlidingLimiter(c, opts)
	if err != nil {
		t.Fatal(err)
	}
	mw, err := SlidingLimit(l, key)
	if err != nil {
		t.Fatal(err)
	}
	return l, mw
}

func TestSlidingLimitMiddleware(t *testing.T) {
	zlogtest.Discard(t)
	t.Setenv(kitexx.TenantEnv, "tenant-a")
	srv := miniredis.RunT(t)
	c, err := redisx.Open(context.Background(), redisx.Target{Addr: srv.Addr()}, redisx.Config{}, "api")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	_, mw := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-user"}, SlidingLimitUser)
	h := server.New(server.WithDisablePrintRoute(true))
	h.Use(func(ctx context.Context, c *app.RequestContext) {
		if uid, err := strconv.ParseInt(string(c.GetHeader("X-Test-User")), 10, 64); err == nil {
			ctx = kitexx.WithIdentity(ctx, authx.Identity{Realm: authx.RealmMember, UID: uid})
		}
		c.Next(ctx)
	})
	calls := 0
	h.GET("/user", mw, func(ctx context.Context, c *app.RequestContext) {
		calls++
		res, ok := SlidingLimitResult(c)
		if !ok {
			t.Error("handler has no limiter result")
		}
		c.String(200, strconv.Itoa(res.Remaining))
	})
	get := func(uid string) *ut.ResponseRecorder {
		if uid == "" {
			return ut.PerformRequest(h.Engine, "GET", "/user", nil)
		}
		return ut.PerformRequest(h.Engine, "GET", "/user?tenant_id=other&uid=99", nil, ut.Header{Key: "X-Test-User", Value: uid})
	}

	if w := get(""); w.Code != 401 {
		t.Fatalf("anonymous: %d %s", w.Code, w.Body.String())
	}
	w := get("7")
	if w.Code != 200 || w.Body.String() != "1" || w.Header().Get("X-RateLimit-Limit") != "2" || w.Header().Get("X-RateLimit-Remaining") != "1" {
		t.Fatalf("first: %d %s", w.Code, w.Body.String())
	}
	if w := get("7"); w.Code != 200 || w.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("second: %d %s", w.Code, w.Body.String())
	}
	before := testutil.ToFloat64(metricsx.HTTPRequestsRejected.WithLabelValues("rate_limit"))
	w = get("7")
	retry, _ := strconv.Atoi(w.Header().Get("Retry-After"))
	if w.Code != 429 || !strings.Contains(w.Body.String(), `"code":1008`) || retry < 1 || retry > 60 {
		t.Fatalf("third: %d %s retry=%q", w.Code, w.Body.String(), w.Header().Get("Retry-After"))
	}
	if got := testutil.ToFloat64(metricsx.HTTPRequestsRejected.WithLabelValues("rate_limit")) - before; got != 1 {
		t.Errorf("http rejection metric increased by %v", got)
	}
	if calls != 2 {
		t.Errorf("handler called %d times, want 2", calls)
	}
	if w := get("8"); w.Code != 200 {
		t.Errorf("other user: %d", w.Code)
	}
	t.Setenv(kitexx.TenantEnv, "tenant-b")
	if w := get("7"); w.Code != 200 {
		t.Errorf("same user in other tenant: %d", w.Code)
	}

	families, err := metricsx.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range families {
		if f.GetName() != "sliding_limit_rejected_total" && f.GetName() != "sliding_limit_degraded_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, p := range m.GetLabel() {
				if p.GetName() != "limiter" && p.GetName() != "policy" {
					t.Errorf("%s has unexpected label %s", f.GetName(), p.GetName())
				}
				if p.GetName() == "limiter" && p.GetValue() == "http-user" {
					found = true
				}
			}
		}
	}
	if !found {
		t.Error("no sliding limit metric recorded")
	}
}

func TestSlidingLimitMiddlewareFailuresAndIPGuard(t *testing.T) {
	zlogtest.Discard(t)
	srv := miniredis.RunT(t)
	c, err := redisx.Open(context.Background(), redisx.Target{Addr: srv.Addr()}, redisx.Config{}, "api")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	account := func(_ context.Context, c *app.RequestContext) ([]string, error) {
		a := c.Query("account")
		if a == "bad" {
			return nil, errors.New("bad account")
		}
		if a == "" {
			return nil, nil
		}
		return []string{a}, nil
	}
	_, closed := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-closed"}, account)
	_, open := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-open", FailurePolicy: redisx.FailOpen}, account)

	h := server.New(server.WithDisablePrintRoute(true))
	var cfg kitexx.GuardConfig
	cfg.Rate.PerIP, _ = kitexx.ParseRate("5/m")
	h.Use(Guard(h, cfg, c, "api"))
	ok := func(ctx context.Context, c *app.RequestContext) { c.String(200, "ok") }
	h.GET("/closed", closed, ok)
	h.GET("/open", open, ok)

	get := func(path string) *ut.ResponseRecorder {
		return ut.PerformRequest(h.Engine, "GET", path, nil)
	}
	for _, p := range []string{"/closed", "/closed?account=bad"} {
		if w := get(p); w.Code != 400 {
			t.Errorf("%s: %d %s", p, w.Code, w.Body.String())
		}
	}

	srv.SetError("LOADING Redis is loading the dataset in memory")
	w := get("/closed?account=alice")
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"code":5001`) || w.Header().Get("Retry-After") != "1" {
		t.Errorf("fail closed: %d %s", w.Code, w.Body.String())
	}
	w = get("/open?account=alice")
	if w.Code != 200 || w.Header().Get("X-RateLimit-Remaining") != "" {
		t.Errorf("fail open: %d %s", w.Code, w.Body.String())
	}
	srv.SetError("")

	// The existing IP guard still counts requests, including those that the
	// sliding limiter lets through.
	h2 := server.New(server.WithDisablePrintRoute(true))
	cfg.Rate.PerIP, _ = kitexx.ParseRate("2/m")
	h2.Use(Guard(h2, cfg, c, "api-ip"))
	_, generous := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-generous", Limit: 100}, account)
	h2.GET("/r", generous, ok)
	for i := 0; i < 2; i++ {
		if w := ut.PerformRequest(h2.Engine, "GET", fmt.Sprintf("/r?account=a%d", i), nil); w.Code != 200 {
			t.Fatalf("request %d: %d", i, w.Code)
		}
	}
	if w := ut.PerformRequest(h2.Engine, "GET", "/r?account=a3", nil); w.Code != 429 {
		t.Errorf("IP guard: %d %s", w.Code, w.Body.String())
	}

	if _, err := SlidingLimit(nil, account); err == nil {
		t.Error("nil limiter accepted")
	}
	l, _ := redisx.NewSlidingLimiter(c, redisx.SlidingLimiterOptions{Name: "x", Window: time.Second, Limit: 1})
	if _, err := SlidingLimit(l, nil); err == nil {
		t.Error("nil key accepted")
	}
}

func TestSlidingLimitMiddlewareServer(t *testing.T) {
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR not set")
	}
	zlogtest.Discard(t)
	c, err := redisx.Open(context.Background(), redisx.Target{Addr: addr}, redisx.Config{}, "api")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, mw := hertzSliding(t, c, redisx.SlidingLimiterOptions{
		Name: "http-server", Limit: 1, Window: time.Second,
		Namespace: fmt.Sprintf("hertz-sliding-%d", time.Now().UnixNano()),
	}, func(_ context.Context, c *app.RequestContext) ([]string, error) {
		return []string{c.Param("id")}, nil
	})
	h := server.New(server.WithDisablePrintRoute(true))
	h.GET("/r/:id", mw, func(ctx context.Context, c *app.RequestContext) { c.String(200, "ok") })
	for _, tc := range []struct {
		path string
		code int
	}{{"/r/1", 200}, {"/r/1", 429}, {"/r/2", 200}} {
		if w := ut.PerformRequest(h.Engine, "GET", tc.path, nil); w.Code != tc.code {
			t.Errorf("%s: %d %s, want %d", tc.path, w.Code, w.Body.String(), tc.code)
		}
	}
}

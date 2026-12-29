package hertzx

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/redisx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestSlidingLimitCancellationAndRejectionLogs(t *testing.T) {
	logs := zlogtest.Capture(t)
	srv := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer c.Close()

	key := func(_ context.Context, c *app.RequestContext) ([]string, error) {
		return []string{c.Param("id")}, nil
	}
	l, mw := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-response", Limit: 1}, key)
	_, other := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-response-other", Limit: 1}, key)
	second, err := SlidingLimit(l, key)
	if err != nil {
		t.Fatal(err)
	}

	h := server.New(server.WithDisablePrintRoute(true))
	h.Use(func(ctx context.Context, c *app.RequestContext) {
		switch c.Query("context") {
		case "cancel":
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		case "deadline":
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
			defer cancel()
		}
		c.Next(ctx)
	})
	calls := 0
	ok := func(_ context.Context, c *app.RequestContext) {
		calls++
		c.String(200, "ok")
	}
	h.GET("/r/:id", mw, ok)
	h.GET("/same/:id", second, ok)
	h.GET("/other/:id", other, ok)
	get := func(path string) *ut.ResponseRecorder {
		return ut.PerformRequest(h.Engine, "GET", path, nil)
	}

	if w := get("/r/secret-user?context=cancel"); w.Code != 499 || w.Header().Get("Retry-After") != "" {
		t.Errorf("canceled: %d retry=%q", w.Code, w.Header().Get("Retry-After"))
	}
	if w := get("/r/secret-user?context=deadline"); w.Code != 503 {
		t.Errorf("deadline: %d", w.Code)
	}
	if calls != 0 {
		t.Fatalf("handler ran %d times after context ended", calls)
	}

	if w := get("/r/secret-user"); w.Code != 200 {
		t.Fatalf("first: %d", w.Code)
	}
	before := testutil.ToFloat64(metricsx.HTTPRequestsRejected.WithLabelValues("rate_limit"))
	for _, p := range []string{"/r/secret-user?token=private", "/r/secret-user", "/same/secret-user", "/other/secret-user"} {
		get(p)
	}
	if w := get("/other/secret-user"); w.Code != 429 {
		t.Errorf("other limiter: %d", w.Code)
	}
	// Three rejections on the first limiter and one on the second.
	if got := testutil.ToFloat64(metricsx.HTTPRequestsRejected.WithLabelValues("rate_limit")) - before; got != 4 {
		t.Errorf("rejections = %v, want 4", got)
	}
	var found []zlogtest.Record
	for _, r := range logs.Records() {
		if r.Msg == "sliding limit: rate limited" {
			found = append(found, r)
		}
	}
	if len(found) != 2 {
		t.Fatalf("rejection logs = %d, want one per limiter:\n%s", len(found), logs.String())
	}
	r := found[0]
	if r.Level != "WARN" || r.Fields["limiter"] != "http-response" || r.Fields["route"] != "/r/:id" || r.Fields["retry_after"] == nil {
		t.Errorf("unexpected log: %+v", r)
	}
	if found[1].Fields["limiter"] != "http-response-other" {
		t.Errorf("unexpected second log: %+v", found[1])
	}
	if s := logs.String(); strings.Contains(s, "secret-user") || strings.Contains(s, "private") {
		t.Errorf("log contains request data: %s", s)
	}
}

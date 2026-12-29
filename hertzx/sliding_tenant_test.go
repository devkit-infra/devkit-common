package hertzx

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/redisx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestSlidingLimitMissingTenantIsServerError(t *testing.T) {
	logs := zlogtest.Capture(t)
	s, err := tenantx.Build(map[string]string{"a.example.com": "tenant_a"})
	if err != nil {
		t.Fatal(err)
	}
	prev := tenantx.Current()
	tenantx.Install(tenantx.NewManager(s))
	t.Cleanup(func() { tenantx.Install(prev) })

	srv := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer c.Close()
	_, mw := hertzSliding(t, c, redisx.SlidingLimiterOptions{Name: "http-tenant"}, SlidingLimitUser)
	h := server.New(server.WithDisablePrintRoute(true))
	h.Use(func(ctx context.Context, c *app.RequestContext) {
		ctx = kitexx.WithIdentity(ctx, authx.Identity{Realm: authx.RealmMember, UID: 7})
		if c.Query("tenant") == "1" {
			ctx = tenantx.With(ctx, "tenant_a")
		}
		c.Next(ctx)
	})
	called := false
	h.GET("/r", mw, func(ctx context.Context, c *app.RequestContext) {
		called = true
		c.String(200, "ok")
	})
	if w := ut.PerformRequest(h.Engine, "GET", "/r", nil); w.Code != 500 {
		t.Fatalf("missing tenant: %d %s", w.Code, w.Body.String())
	}
	if called {
		t.Error("handler ran without a tenant")
	}
	if !logs.Has("ERROR", "sliding limit: request has no tenant; install the tenant middleware before SlidingLimit") {
		t.Error("missing tenant was not logged")
	}
	if w := ut.PerformRequest(h.Engine, "GET", "/r?tenant=1", nil); w.Code != 200 {
		t.Fatalf("with tenant: %d %s", w.Code, w.Body.String())
	}
}

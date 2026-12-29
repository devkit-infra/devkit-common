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
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

const spec = `openapi: 3.0.3
paths:
  /v1/auth/login:
    post:
      security: []
  /v1/member/getProfile:
    post:
      security:
        - bearerAuth: []
`

func TestRequireLogin(t *testing.T) {
	zlogtest.Capture(t)
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer rdb.Close()
	cfg := authx.Config{Enabled: true, Issuer: "shop", Secret: "0123456789abcdef0123456789abcdef", Realm: authx.RealmMember, AccessTTL: config.Duration(time.Hour)}
	iss, _ := authx.NewIssuer(cfg, rdb)
	ver, _ := authx.NewVerifier(cfg, rdb)
	h := server.New(server.WithDisablePrintRoute(true))
	RequireLogin(h, ver, []byte(spec))
	var seen int64
	var seenToken string
	h.POST("/v1/auth/login", func(ctx context.Context, c *app.RequestContext) { c.String(200, "public") })
	h.POST("/v1/member/getProfile", func(ctx context.Context, c *app.RequestContext) {
		seen = kitexx.MustUID(ctx)
		seenToken = kitexx.Token(ctx) // passed along for the services downstream to check
		c.String(200, "ok")
	})
	h.GET("/ping", func(ctx context.Context, c *app.RequestContext) { c.String(200, "pong") })

	if w := ut.PerformRequest(h.Engine, "POST", "/v1/auth/login", nil); w.Code != 200 {
		t.Errorf("public: %d", w.Code)
	}
	if w := ut.PerformRequest(h.Engine, "GET", "/ping", nil); w.Code != 200 {
		t.Errorf("framework path: %d", w.Code)
	}
	if w := ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil); w.Code != 401 || !strings.Contains(w.Body.String(), `"code":1004`) {
		t.Errorf("no token: %d %s", w.Code, w.Body.String())
	}
	tk, _ := iss.Login(context.Background(), authx.RealmMember, 42)
	if w := ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil, ut.Header{Key: "Authorization", Value: "Bearer " + tk.AccessToken}); w.Code != 200 || seen != 42 || seenToken != tk.AccessToken {
		t.Errorf("with token: %d uid=%d token passed along=%v", w.Code, seen, seenToken == tk.AccessToken)
	}
	iss.RevokeAll(context.Background(), authx.RealmMember, 42, "disabled")
	w := ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil, ut.Header{Key: "Authorization", Value: "Bearer " + tk.AccessToken})
	if w.Code != 401 || !strings.Contains(w.Body.String(), `"code":1005`) || !strings.Contains(w.Body.String(), `"reason":"disabled"`) {
		t.Errorf("revoked: %d %s", w.Code, w.Body.String())
	}
	// kicked by a newer login: the answer says so
	tk, _ = iss.Login(context.Background(), authx.RealmMember, 42)
	_, _ = iss.Login(context.Background(), authx.RealmMember, 42)
	w = ut.PerformRequest(h.Engine, "POST", "/v1/member/getProfile", nil, ut.Header{Key: "Authorization", Value: "Bearer " + tk.AccessToken})
	if !strings.Contains(w.Body.String(), `"reason":"replaced"`) {
		t.Errorf("replaced: %s", w.Body.String())
	}
}

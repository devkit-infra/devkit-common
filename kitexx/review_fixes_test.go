package kitexx

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestClientTokenPathWarnsOutsideLocalWhenMissing(t *testing.T) {
	warnedMissingSvcToken.Store(false)
	t.Cleanup(func() { warnedMissingSvcToken.Store(false) })

	t.Setenv("APP_ENV", "prod")
	t.Setenv("SERVICE_IDENTITY_DIR", "")
	buf := zlogtest.Capture(t)

	if got := clientTokenPathOf(Config{}); got != "" {
		t.Fatalf("got %q, want empty", got)
	}
	if !strings.Contains(buf.String(), "service_identity.dir is not set") {
		t.Fatalf("expected warning in non-local env, got logs: %s", buf.String())
	}
}

func TestClientTokenPathSilentInLocalEnv(t *testing.T) {
	warnedMissingSvcToken.Store(false)
	t.Cleanup(func() { warnedMissingSvcToken.Store(false) })

	t.Setenv("APP_ENV", "local")
	t.Setenv("SERVICE_IDENTITY_DIR", "")
	buf := zlogtest.Capture(t)

	if got := clientTokenPathOf(Config{}); got != "" {
		t.Fatalf("got %q, want empty", got)
	}
	if strings.Contains(buf.String(), "service_identity.dir is not set") {
		t.Fatalf("unexpected warning in local env: %s", buf.String())
	}
}

func TestReadinessUsesDedicatedRedisProbeClient(t *testing.T) {
	srv := miniredis.RunT(t)
	// Business Redis client points at an unreachable address; dedicated probe
	// client points at the healthy server. /readyz must succeed using the
	// dedicated probe client without touching the business pool.
	brokenBiz := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer brokenBiz.Close()
	probe := redis.NewClient(&redis.Options{Addr: srv.Addr(), PoolSize: 1})
	defer probe.Close()

	rt := &Runtime{
		Redis:      brokenBiz,
		redisProbe: probe,
	}
	rt.Config.Redis.Enabled = true
	h := rt.Health()
	h.MarkReady()

	resp := h.Check(context.Background())
	if resp.Code != http.StatusOK {
		t.Fatalf("readiness failed with dedicated probe client: %d %s", resp.Code, string(resp.Body))
	}
}

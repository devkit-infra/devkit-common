package hertzx

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"syscall"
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

func healthAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func healthRuntime(t *testing.T, change func(*Config)) *kitexx.Runtime {
	t.Helper()
	t.Setenv("APP_ENV", "local")
	var cfg Config
	cfg.Service.Name = "gateway"
	cfg.Service.Addr = healthAddr(t)
	cfg.RegistryDisabled = true
	cfg.Log.Output = io.Discard
	if change != nil {
		change(&cfg)
	}
	rt, err := kitexx.NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	zlogtest.Discard(t)
	t.Cleanup(kitexx.RunShutdownHooks)
	return rt
}

func TestProbesBypassGatewayChecks(t *testing.T) {
	rt := healthRuntime(t, func(cfg *Config) {
		rate, err := kitexx.ParseRate("1/m")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Guard.Rate.PerIP = rate
		cfg.Client.Device = kitexx.DeviceConfig{Required: true, Types: []string{"PC"}}
	})
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}

	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer rdb.Close()
	ver, err := authx.NewVerifier(authx.Config{Enabled: true, Issuer: "shop", Secret: "0123456789abcdef0123456789abcdef", Realm: authx.RealmMember, AccessTTL: config.Duration(time.Hour)}, rdb)
	if err != nil {
		t.Fatal(err)
	}
	RequireLogin(h, ver, []byte(spec))
	// A service's own tenant check, installed in app.Setup.
	h.Use(func(ctx context.Context, c *app.RequestContext) {
		if len(c.GetHeader("X-Tenant")) == 0 {
			c.AbortWithStatus(403)
			return
		}
		c.Next(ctx)
	})
	h.GET("/business", func(_ context.Context, c *app.RequestContext) { c.String(200, "ok") })

	if w := ut.PerformRequest(h.Engine, "GET", "/readyz", nil); w.Code != 503 {
		t.Errorf("before startup: /readyz %d %s", w.Code, w.Body.String())
	}
	rt.Health().MarkReady()
	for i := 0; i < 5; i++ {
		for _, path := range []string{"/healthz", "/readyz"} {
			if w := ut.PerformRequest(h.Engine, "GET", path, nil); w.Code != 200 {
				t.Errorf("%s: %d %s", path, w.Code, w.Body.String())
			}
		}
	}
	if w := ut.PerformRequest(h.Engine, "GET", "/business", nil); w.Body.String() == "ok" {
		t.Error("business route lost its gateway checks")
	}

	// The same middleware also lets probes through when a service mounts it
	// on its own engine.
	custom := server.New(server.WithDisablePrintRoute(true))
	custom.Use(Guard(custom, rt.Config.Guard, nil, "gateway"), Client(rt.Config.Client))
	RequireLogin(custom, ver, []byte(spec))
	for _, path := range []string{"/healthz", "/readyz", "/business"} {
		custom.GET(path, func(_ context.Context, c *app.RequestContext) { c.String(200, "ok") })
	}
	for i := 0; i < 3; i++ {
		for _, path := range []string{"/healthz", "/readyz"} {
			if w := ut.PerformRequest(custom.Engine, "GET", path, nil); w.Code != 200 {
				t.Errorf("custom engine %s: %d %s", path, w.Code, w.Body.String())
			}
		}
	}
	post := server.New(server.WithDisablePrintRoute(true))
	RequireLogin(post, ver, []byte(spec))
	post.POST("/healthz", func(_ context.Context, c *app.RequestContext) { c.String(200, "ok") })
	if w := ut.PerformRequest(post.Engine, "POST", "/healthz", nil); w.Code != 401 {
		t.Errorf("POST /healthz: %d, want 401", w.Code)
	}
}

func httpProbe(addr, path string) int {
	c := http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := c.Get("http://" + addr + path)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func waitHTTPProbe(t *testing.T, addr, path string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if httpProbe(addr, path) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s did not return %d; last status %d", path, want, httpProbe(addr, path))
}

func TestHTTPShutdownWithoutNacosDrainsBeforeClosing(t *testing.T) {
	metrics := healthAddr(t)
	rt := healthRuntime(t, func(cfg *Config) {
		wait := config.Duration(400 * time.Millisecond)
		cfg.Shutdown.DeregisterWait = &wait
		cfg.Metrics.Enabled = true
		cfg.Metrics.Addr = metrics
	})
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	hook := make(chan [2]int, 1)
	OnShutdown("probes", func() error {
		hook <- [2]int{httpProbe(metrics, "/healthz"), httpProbe(metrics, "/readyz")}
		return nil
	})

	stop := make(chan os.Signal, 1)
	done := make(chan error, 1)
	go func() { done <- run(h, rt.Config, stop) }()
	addr := rt.Config.Service.Addr
	waitHTTPProbe(t, addr, "/readyz", 200)

	start := time.Now()
	stop <- syscall.SIGTERM
	waitHTTPProbe(t, addr, "/readyz", 503)
	if code := httpProbe(addr, "/healthz"); code != 200 {
		t.Errorf("liveness while draining: %d", code)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP server did not stop")
	}
	if time.Since(start) < 350*time.Millisecond {
		t.Errorf("stopped after %s without the draining wait", time.Since(start))
	}
	select {
	case got := <-hook:
		if got != [2]int{200, 503} {
			t.Errorf("metrics probes during shutdown hook: %v", got)
		}
	default:
		t.Error("shutdown hook did not run")
	}
}

func TestHTTPSignalDuringStartupMarksDrainingImmediately(t *testing.T) {
	rt := healthRuntime(t, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	rt.OnStart("blocked", func() error {
		close(entered)
		<-release
		return nil
	})
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	zero := config.Duration(0)
	rt.Config.Shutdown.DeregisterWait = &zero

	stop := make(chan os.Signal, 1)
	done := make(chan error, 1)
	go func() { done <- run(h, rt.Config, stop) }()
	<-entered
	stop <- syscall.SIGTERM
	deadline := time.Now().Add(3 * time.Second)
	for !rt.Health().Draining() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	draining := rt.Health().Draining()
	close(release)
	if !draining {
		t.Error("signal during startup did not mark the instance draining")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP server did not stop")
	}
	if rt.Health().Ready() {
		t.Error("instance became ready after receiving a termination signal")
	}
}

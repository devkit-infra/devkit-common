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

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/ut"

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

func TestBusinessPortDoesNotMountProbes(t *testing.T) {
	rt := healthRuntime(t, nil)
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	// Probes live only on the metrics port, so existing gateways can still
	// register their own /healthz or /readyz routes without panicking and the
	// public port never leaks dependency checks.
	h.GET("/healthz", func(_ context.Context, c *app.RequestContext) { c.String(200, "custom-healthz") })
	h.GET("/readyz", func(_ context.Context, c *app.RequestContext) { c.String(200, "custom-readyz") })

	if w := ut.PerformRequest(h.Engine, "GET", "/healthz", nil); w.Code != 200 || w.Body.String() != "custom-healthz" {
		t.Errorf("GET /healthz: %d %q", w.Code, w.Body.String())
	}
	if w := ut.PerformRequest(h.Engine, "GET", "/readyz", nil); w.Code != 200 || w.Body.String() != "custom-readyz" {
		t.Errorf("GET /readyz: %d %q", w.Code, w.Body.String())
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
	waitHTTPProbe(t, metrics, "/readyz", 200)

	start := time.Now()
	stop <- syscall.SIGTERM
	waitHTTPProbe(t, metrics, "/readyz", 503)
	if code := httpProbe(metrics, "/healthz"); code != 200 {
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

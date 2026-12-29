package kitexx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cloudwego/kitex/pkg/registry"
	"github.com/cloudwego/kitex/server/genericserver"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kfake"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/kafkax"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/redisx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type healthDB struct{ fail *atomic.Bool }

func (d healthDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d healthDB) Driver() driver.Driver                        { return nil }
func (d healthDB) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("not used") }
func (d healthDB) Begin() (driver.Tx, error)                    { return nil, errors.New("not used") }
func (d healthDB) Close() error                                 { return nil }
func (d healthDB) Ping(context.Context) error {
	if d.fail.Load() {
		return errors.New("mysql secret-host unavailable")
	}
	return nil
}

func freeHealthAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

func probeStatus(addr, path string) (int, string) {
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + addr + path)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func expectProbe(t *testing.T, h *Health, live bool, code int) readinessResponse {
	t.Helper()
	var p ProbeResponse
	if live {
		p = h.Live()
	} else {
		p = h.Check(context.Background())
	}
	if p.Code != code {
		t.Fatalf("live=%v: status %d, want %d; body %s", live, p.Code, code, p.Body)
	}
	var out readinessResponse
	if !live {
		if err := json.Unmarshal(p.Body, &out); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func TestReadinessChecksEnabledDependencies(t *testing.T) {
	zlogtest.Discard(t)
	resetShutdownHooks(t)
	t.Setenv("APP_ENV", "local")

	rds := miniredis.RunT(t)
	kc, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	var closeKafka sync.Once
	defer closeKafka.Do(kc.Close)

	var cfg Config
	cfg.Service.Name = "ser-health"
	cfg.RegistryDisabled = true
	cfg.Log.Output = io.Discard
	cfg.Redis = redisx.Config{Enabled: true, Addr: rds.Addr()}
	cfg.Kafka = kafkax.Config{Enabled: true, Brokers: kc.ListenAddrs()}
	cfg.Metrics = metricsx.Config{Enabled: true, Addr: freeHealthAddr(t)}
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(RunShutdownHooks)

	var dbFail atomic.Bool
	sqlDB := sql.OpenDB(healthDB{fail: &dbFail})
	defer sqlDB.Close()
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: sqlDB, SkipInitializeWithVersion: true}),
		&gorm.Config{Logger: logger.Discard, DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	rt.DB = db
	rt.Config.MySQL.Enabled = true

	h := rt.Health()
	addr := cfg.Metrics.Addr
	if code, body := probeStatus(addr, "/readyz"); code != 503 {
		t.Fatalf("before startup: %d %s", code, body)
	}
	if code, body := probeStatus(addr, "/healthz"); code != 200 {
		t.Fatalf("liveness during startup: %d %s", code, body)
	}

	h.MarkReady()
	got := expectProbe(t, h, false, 200)
	for _, name := range []string{"mysql", "redis", "kafka"} {
		if got.Checks[name] != "ok" {
			t.Errorf("%s: %+v", name, got)
		}
	}

	dbFail.Store(true)
	if code, body := probeStatus(addr, "/readyz"); code != 503 {
		t.Errorf("mysql down: %d %s", code, body)
	}
	if p := h.Check(context.Background()); strings.Contains(string(p.Body), "secret") {
		t.Errorf("readiness exposed an internal error: %s", p.Body)
	}
	expectProbe(t, h, true, 200)
	dbFail.Store(false)

	rds.SetError("ERR unavailable")
	if got := expectProbe(t, h, false, 503); got.Checks["redis"] != "unavailable" {
		t.Errorf("redis down: %+v", got)
	}
	expectProbe(t, h, true, 200)
	rds.SetError("")
	expectProbe(t, h, false, 200)

	closeKafka.Do(kc.Close)
	_ = rt.Kafka.Close()
	if got := expectProbe(t, h, false, 200); got.Checks["kafka"] != "degraded" {
		t.Errorf("non-critical kafka down: %+v", got)
	}

	critical := newHealth(&Runtime{Config: rt.Config, DB: rt.DB, Redis: rt.Redis, Kafka: rt.Kafka})
	critical.rt.Config.Kafka.Critical = true
	critical.MarkReady()
	if got := expectProbe(t, critical, false, 503); got.Checks["kafka"] != "unavailable" {
		t.Errorf("critical kafka down: %+v", got)
	}

	h.BeginShutdown()
	h.MarkReady()
	if got := expectProbe(t, h, false, 503); got.Status != "draining" {
		t.Errorf("draining: %+v", got)
	}
	expectProbe(t, h, true, 200)
}

func TestReadinessSkipsDisabledDependencies(t *testing.T) {
	// A closed client would fail if it were checked.
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	_ = rdb.Close()
	h := newHealth(&Runtime{Redis: rdb})
	h.MarkReady()
	if got := expectProbe(t, h, false, 200); len(got.Checks) != 0 {
		t.Errorf("disabled dependencies were checked: %+v", got)
	}

	var cfg Config
	cfg.Redis.Enabled = true
	missing := newHealth(&Runtime{Config: cfg})
	missing.MarkReady()
	expectProbe(t, missing, false, 503)
}

func TestReadinessConcurrentChecksShareOneTimeout(t *testing.T) {
	h := newHealth(nil)
	release := make(chan struct{})
	defer close(release)
	started := make(chan string, 3)
	var calls atomic.Int32
	for _, name := range []string{"mysql", "redis", "kafka"} {
		name := name
		h.checks = append(h.checks, &readinessCheck{name: name, critical: name != "kafka", fn: func(context.Context) error {
			calls.Add(1)
			started <- name
			<-release // ignores cancellation
			return nil
		}})
	}
	h.state = healthReady

	start := time.Now()
	got := expectProbe(t, h, false, 503)
	elapsed := time.Since(start)
	if elapsed < ReadinessTimeout-50*time.Millisecond || elapsed > 1200*time.Millisecond {
		t.Errorf("readiness took %s; want about %s in total", elapsed, ReadinessTimeout)
	}
	if len(started) != 3 {
		t.Errorf("%d checks started concurrently, want 3", len(started))
	}
	if got.Checks["kafka"] != "degraded" || got.Checks["mysql"] != "unavailable" {
		t.Errorf("timeout result: %+v", got)
	}

	// A second probe reuses the checks that are still blocked.
	done := make(chan ProbeResponse, 1)
	go func() { done <- h.Check(context.Background()) }()
	time.Sleep(30 * time.Millisecond)
	h.BeginShutdown()
	select {
	case p := <-done:
		if p.Code != 503 {
			t.Errorf("draining probe: %d %s", p.Code, p.Body)
		}
	case <-time.After(300 * time.Millisecond):
		t.Error("draining did not end the readiness probe immediately")
	}
	if n := calls.Load(); n != 3 {
		t.Errorf("%d dependency calls, want 3", n)
	}
}

func TestMetricsStayUpUntilEveryShutdownHookFinishes(t *testing.T) {
	zlogtest.Discard(t)
	resetShutdownHooks(t)
	t.Setenv("APP_ENV", "local")

	var cfg Config
	cfg.Service.Name = "ser-health"
	cfg.RegistryDisabled = true
	cfg.Log.Output = io.Discard
	cfg.Metrics = metricsx.Config{Enabled: true, Addr: freeHealthAddr(t)}
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h := rt.Health()
	h.MarkReady()

	var checked atomic.Int32
	check := func() error {
		if code, body := probeStatus(cfg.Metrics.Addr, "/healthz"); code != 200 {
			t.Errorf("liveness during shutdown hook: %d %s", code, body)
		}
		if code, body := probeStatus(cfg.Metrics.Addr, "/readyz"); code != 503 {
			t.Errorf("readiness during shutdown hook: %d %s", code, body)
		}
		checked.Add(1)
		return nil
	}
	for _, stage := range []ShutdownStage{StageIngress, StageWorkers, StageService, StageInfra} {
		OnShutdownStage(stage, fmt.Sprint("check ", stage), check)
	}
	// Tracing is registered before metrics and therefore normally runs last.
	OnShutdownStage(StageInfra, "late infra", check)
	RunShutdownHooks()
	if checked.Load() != 5 {
		t.Errorf("%d hooks checked the probes, want 5", checked.Load())
	}
	if code, _ := probeStatus(cfg.Metrics.Addr, "/healthz"); code != 0 {
		t.Errorf("metrics listener still answers after shutdown: %d", code)
	}
	expectProbe(t, h, true, 503)
}

type healthRegistry struct {
	h              *Health
	drainingBefore atomic.Bool
}

func (r *healthRegistry) Register(*registry.Info) error { return nil }
func (r *healthRegistry) Deregister(*registry.Info) error {
	r.drainingBefore.Store(r.h.Draining())
	return nil
}

func TestDelayedRegistryTracksLifecycle(t *testing.T) {
	zlogtest.Discard(t)
	h := newHealth(nil)
	inner := &healthRegistry{h: h}
	d := &delayedRegistry{Registry: inner, health: h}
	if err := d.Register(&registry.Info{}); err != nil {
		t.Fatal(err)
	}
	if !h.Ready() {
		t.Fatal("not ready after registration")
	}
	if err := d.Deregister(&registry.Info{}); err != nil {
		t.Fatal(err)
	}
	if !inner.drainingBefore.Load() {
		t.Fatal("deregistration started before the instance was draining")
	}
}

// The signal tests run in a child process: the second interrupt must kill it.
func TestRPCTerminationSignals(t *testing.T) {
	if os.Getenv("DEVKIT_HEALTH_CHILD") == "1" {
		runHealthChild(t)
		return
	}
	for _, second := range []bool{false, true} {
		t.Run(fmt.Sprintf("second interrupt=%v", second), func(t *testing.T) {
			service, metrics := freeHealthAddr(t), freeHealthAddr(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestRPCTerminationSignals$", "-test.v")
			cmd.Env = append(os.Environ(), "DEVKIT_HEALTH_CHILD=1", "DEVKIT_HEALTH_SERVICE="+service,
				"DEVKIT_HEALTH_METRICS="+metrics, "APP_ENV=local")
			logFile, err := os.CreateTemp(t.TempDir(), "child")
			if err != nil {
				t.Fatal(err)
			}
			defer logFile.Close()
			cmd.Stdout, cmd.Stderr = logFile, logFile
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			defer func() { _ = cmd.Process.Kill() }()
			output := func() string {
				b, _ := os.ReadFile(logFile.Name())
				return string(b)
			}

			wait := func(path string, want int) {
				t.Helper()
				deadline := time.Now().Add(10 * time.Second)
				for time.Now().Before(deadline) {
					if code, _ := probeStatus(metrics, path); code == want {
						return
					}
					select {
					case err := <-done:
						t.Fatalf("child exited: %v\n%s", err, output())
					case <-time.After(20 * time.Millisecond):
					}
				}
				t.Fatalf("%s did not become %d\n%s", path, want, output())
			}
			wait("/readyz", 200)

			sig := syscall.SIGTERM
			if second {
				sig = syscall.SIGINT
			}
			started := time.Now()
			if err := cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			wait("/readyz", 503)
			if code, body := probeStatus(metrics, "/healthz"); code != 200 {
				t.Errorf("liveness while draining: %d %s", code, body)
			}

			if second {
				// Give Kitex time to release its own subscription as well.
				time.Sleep(100 * time.Millisecond)
				if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-done:
					if err == nil {
						t.Errorf("second interrupt did not terminate the process\n%s", output())
					}
					if time.Since(started) > 1500*time.Millisecond {
						t.Errorf("second interrupt waited for draining\n%s", output())
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("second interrupt was ignored\n%s", output())
				}
				return
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("child failed: %v\n%s", err, output())
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("child did not stop\n%s", output())
			}
			if time.Since(started) < 700*time.Millisecond {
				t.Errorf("stopped without the draining wait, after %s", time.Since(started))
			}
		})
	}
}

func runHealthChild(t *testing.T) {
	var cfg Config
	cfg.Service.Name = "ser-health"
	cfg.Service.Addr = os.Getenv("DEVKIT_HEALTH_SERVICE")
	cfg.RegistryDisabled = true
	cfg.Log.Output = io.Discard
	cfg.Metrics = metricsx.Config{Enabled: true, Addr: os.Getenv("DEVKIT_HEALTH_METRICS")}
	wait := config.Duration(800 * time.Millisecond)
	cfg.Shutdown.DeregisterWait = &wait
	cfg.Shutdown.DrainTimeout = config.Duration(100 * time.Millisecond)
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := rt.Options()
	if err != nil {
		t.Fatal(err)
	}
	OnShutdown("verify probes", func() error {
		if code, body := probeStatus(cfg.Metrics.Addr, "/healthz"); code != 200 {
			return fmt.Errorf("liveness: %d %s", code, body)
		}
		if code, body := probeStatus(cfg.Metrics.Addr, "/readyz"); code != 503 {
			return fmt.Errorf("readiness: %d %s", code, body)
		}
		return nil
	})
	svr := genericserver.NewServer(&answerHandler{}, answerGeneric(t), opts...)
	if err := rt.Run(svr); err != nil {
		t.Fatal(err)
	}
}

func TestStartupSignalMarksDraining(t *testing.T) {
	// Keep the test process alive regardless of scheduling.
	guard := make(chan os.Signal, 1)
	signal.Notify(guard, syscall.SIGTERM)
	defer signal.Stop(guard)

	h := newHealth(nil)
	_, stop := signalContext(context.Background(), h.BeginShutdown)
	stop()
	if h.Draining() {
		t.Fatal("releasing the startup context marked the instance draining")
	}

	var ctx context.Context
	ctx, stop = signalContext(context.Background(), h.BeginShutdown)
	defer stop()
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("startup context was not cancelled")
	}
	if !h.Draining() {
		t.Fatal("startup signal did not mark the instance draining")
	}
}

// The goroutine that watches for the start-up signal takes the signal out of
// its channel and then says so. Releasing the watch between the two returned
// at once: Runtime.Run asked health.Draining(), was told no and started the
// server with the signal already consumed.
func TestStartupSignalIsNotLostAtTheHandoff(t *testing.T) {
	guard := make(chan os.Signal, 1)
	signal.Notify(guard, syscall.SIGTERM)
	defer signal.Stop(guard)

	entered := make(chan struct{})
	release := make(chan struct{})
	var marked atomic.Bool
	_, stop := signalContext(context.Background(), func() {
		close(entered) // the signal has left the channel
		<-release
		marked.Store(true)
	})
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the signal did not arrive")
	}

	stopped := make(chan bool, 1)
	go func() {
		stop()
		stopped <- marked.Load()
	}()
	select {
	case <-stopped:
		t.Fatal("stop returned while the signal it had taken was not reported yet")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case seen := <-stopped:
		if !seen {
			t.Fatal("stop returned before the signal was reported")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stop did not return")
	}
	stop() // a second call returns
}

package kitexx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cloudwego/kitex/server"

	"github.com/devkit-infra/devkit-common/metricsx"
)

// ReadinessTimeout is the total time a readiness probe gives to all of its
// dependency checks, which run concurrently.
const ReadinessTimeout = 500 * time.Millisecond

type healthState int32

const (
	healthStarting healthState = iota
	healthReady
	healthDraining
	healthStopped
)

// Health is the lifecycle state behind /healthz and /readyz, which the
// metrics listener serves. kitexx and hertzx report to one instance per
// Runtime; neither serves the probes on the service's own port.
type Health struct {
	mu             sync.Mutex
	state          healthState
	rt             *Runtime
	checks         []*readinessCheck
	draining       chan struct{}
	rpcServer      server.Server
	signalReceived bool
}

type readinessCheck struct {
	name     string
	critical bool
	fn       func(context.Context) error

	mu     sync.Mutex
	flight *readinessFlight
}

type readinessFlight struct {
	done chan struct{}
	err  error
}

var (
	currentHealth atomic.Pointer[Health]
	healthInitMu  sync.Mutex
)

func newHealth(rt *Runtime) *Health {
	return &Health{rt: rt, draining: make(chan struct{})}
}

func installHealth(h *Health) {
	currentHealth.Store(h)
	metricsx.SetProbeHandlers(h.LiveHandler(), h.ReadyHandler())
}

// Health returns the lifecycle state of the runtime.
func (rt *Runtime) Health() *Health {
	healthInitMu.Lock()
	defer healthInitMu.Unlock()
	if rt == nil {
		if h := currentHealth.Load(); h != nil {
			return h
		}
		h := newHealth(nil)
		installHealth(h)
		return h
	}
	if rt.health == nil {
		rt.health = newHealth(rt)
		if currentHealth.Load() == nil {
			installHealth(rt.health)
		}
	}
	return rt.health
}

func processHealth() *Health {
	healthInitMu.Lock()
	defer healthInitMu.Unlock()
	if h := currentHealth.Load(); h != nil {
		return h
	}
	h := newHealth(nil)
	installHealth(h)
	return h
}

// Ready reports whether the server has finished starting and has not begun
// to shut down. It does not contact external services.
func (h *Health) Ready() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state == healthReady
}

// Draining reports whether shutdown has begun.
func (h *Health) Draining() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state == healthDraining || h.state == healthStopped
}

// BeginShutdown makes readiness fail immediately. Liveness stays successful
// until the shutdown hooks have finished. Calling it more than once is safe.
func (h *Health) BeginShutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state == healthStarting || h.state == healthReady {
		h.state = healthDraining
		close(h.draining)
	}
}

func (h *Health) stopped() {
	h.BeginShutdown()
	h.mu.Lock()
	h.state = healthStopped
	h.mu.Unlock()
}

// MarkReady records that the server is listening and registered. A runtime
// that is already draining never becomes ready again.
func (h *Health) MarkReady() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state != healthStarting {
		return
	}
	if h.rt != nil {
		h.checks = h.rt.readinessChecks()
	}
	h.state = healthReady
}

func (rt *Runtime) readinessChecks() []*readinessCheck {
	var checks []*readinessCheck
	missing := func(name string) func(context.Context) error {
		return func(context.Context) error { return fmt.Errorf("%s is enabled but not connected", name) }
	}
	if rt.Config.MySQL.Enabled {
		fn := missing("mysql")
		if probeDB := rt.mysqlProbe; probeDB != nil {
			fn = func(ctx context.Context) error { return probeDB.PingContext(ctx) }
		} else if db := rt.DB; db != nil {
			fn = func(ctx context.Context) error {
				sqlDB, err := db.DB()
				if err != nil {
					return err
				}
				return sqlDB.PingContext(ctx)
			}
		}
		checks = append(checks, &readinessCheck{name: "mysql", critical: true, fn: fn})
	}
	if rt.Config.Redis.Enabled {
		fn := missing("redis")
		if rdb := rt.redisProbe; rdb != nil {
			fn = func(ctx context.Context) error { return rdb.Ping(ctx).Err() }
		} else if rdb := rt.Redis; rdb != nil {
			fn = func(ctx context.Context) error { return rdb.Ping(ctx).Err() }
		}
		checks = append(checks, &readinessCheck{name: "redis", critical: true, fn: fn})
	}
	if rt.Config.Kafka.Enabled {
		fn := missing("kafka")
		if k := rt.Kafka; k != nil {
			fn = k.Ping
		}
		checks = append(checks, &readinessCheck{name: "kafka", critical: rt.Config.Kafka.Critical, fn: fn})
	}
	return checks
}

// start shares an outstanding check between concurrent probes, so a
// dependency that ignores cancellation cannot accumulate goroutines.
func (c *readinessCheck) start() *readinessFlight {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.flight != nil {
		return c.flight
	}
	f := &readinessFlight{done: make(chan struct{})}
	c.flight = f
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), ReadinessTimeout)
		defer cancel()
		defer func() {
			if r := recover(); r != nil {
				f.err = fmt.Errorf("%s readiness check panicked", c.name)
			}
			c.mu.Lock()
			c.flight = nil
			close(f.done)
			c.mu.Unlock()
		}()
		f.err = c.fn(ctx)
	}()
	return f
}

type readinessResponse struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

func stateName(s healthState) string {
	switch s {
	case healthStarting:
		return "starting"
	case healthReady:
		return "ready"
	case healthDraining:
		return "draining"
	default:
		return "stopped"
	}
}

// ProbeResponse is the status and body of a probe, as the metrics listener
// answers it.
type ProbeResponse struct {
	Code        int
	ContentType string
	Body        []byte
}

func jsonProbe(code int, body readinessResponse) ProbeResponse {
	b, _ := json.Marshal(body)
	return ProbeResponse{Code: code, ContentType: "application/json", Body: append(b, '\n')}
}

// Live checks only the process lifecycle, never external services.
func (h *Health) Live() ProbeResponse {
	h.mu.Lock()
	stopped := h.state == healthStopped
	h.mu.Unlock()
	if stopped {
		return ProbeResponse{Code: http.StatusServiceUnavailable, ContentType: "text/plain; charset=utf-8", Body: []byte("stopped")}
	}
	return ProbeResponse{Code: http.StatusOK, ContentType: "text/plain; charset=utf-8", Body: []byte("ok")}
}

// Check runs the readiness checks. Error details are not returned: the
// endpoint needs no login.
func (h *Health) Check(parent context.Context) ProbeResponse {
	if parent == nil {
		parent = context.Background()
	}
	h.mu.Lock()
	state, checks, draining := h.state, h.checks, h.draining
	h.mu.Unlock()
	if state != healthReady {
		return jsonProbe(http.StatusServiceUnavailable, readinessResponse{Status: stateName(state)})
	}

	ctx, cancel := context.WithTimeout(parent, ReadinessTimeout)
	defer cancel()

	type result struct {
		index int
		err   error
	}
	results := make(chan result, len(checks))
	for i, c := range checks {
		f := c.start()
		go func() {
			select {
			case <-f.done:
				results <- result{index: i, err: f.err}
			case <-ctx.Done():
				results <- result{index: i, err: ctx.Err()}
			}
		}()
	}

	errs := make([]error, len(checks))
	completed := make([]bool, len(checks))
	remaining := len(checks)
loop:
	for remaining > 0 {
		select {
		case r := <-results:
			errs[r.index] = r.err
			completed[r.index] = true
			remaining--
		case <-draining:
			break loop
		case <-ctx.Done():
			break loop
		}
	}

	h.mu.Lock()
	state = h.state
	h.mu.Unlock()
	if state != healthReady {
		return jsonProbe(http.StatusServiceUnavailable, readinessResponse{Status: stateName(state)})
	}

	resp := readinessResponse{Status: "ready", Checks: make(map[string]string, len(checks))}
	code := http.StatusOK
	for i, c := range checks {
		err := errs[i]
		if !completed[i] {
			err = ctx.Err()
			if err == nil {
				err = errors.New("readiness check did not finish")
			}
		}
		switch {
		case err == nil:
			resp.Checks[c.name] = "ok"
		case c.critical:
			resp.Checks[c.name] = "unavailable"
			resp.Status = "not_ready"
			code = http.StatusServiceUnavailable
		default:
			resp.Checks[c.name] = "degraded"
		}
	}
	return jsonProbe(code, resp)
}

func probeHandler(fn func(context.Context) ProbeResponse) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := fn(r.Context())
		w.Header().Set("Content-Type", p.ContentType)
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(p.Code)
		if r.Method != http.MethodHead {
			_, _ = w.Write(p.Body)
		}
	})
}

// LiveHandler serves liveness for the standard library's HTTP server.
func (h *Health) LiveHandler() http.Handler {
	return probeHandler(func(context.Context) ProbeResponse { return h.Live() })
}

// ReadyHandler serves readiness for the standard library's HTTP server.
func (h *Health) ReadyHandler() http.Handler {
	return probeHandler(h.Check)
}

// watchTermination observes termination signals alongside Kitex, which keeps
// its own subscription and still stops the server. Go delivers every signal
// to every subscriber. The observer unsubscribes after the first signal, so
// a second Ctrl-C keeps its default behavior.
func watchTermination(h *Health) func() {
	sigs := make(chan os.Signal, 1)
	notifications := []os.Signal{syscall.SIGINT, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) {
		notifications = append(notifications, syscall.SIGHUP)
	}
	signal.Notify(sigs, notifications...)
	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		defer signal.Stop(sigs)
		select {
		case <-sigs:
			h.mu.Lock()
			h.signalReceived = true
			h.mu.Unlock()
			h.BeginShutdown()
			signal.Stop(sigs)
		case <-done:
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			signal.Stop(sigs)
			close(done)
			<-exited
		})
	}
}

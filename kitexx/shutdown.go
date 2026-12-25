package kitexx

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/cloudwego/kitex/pkg/registry"

	"github.com/devkit-infra/devkit-common/zlog"
)

// delayedRegistry keeps the listener open for a while after deregistering.
//
// Kitex stops in the order: deregister, then close the listener at once.
// Callers, however, keep using their cached instance list until Nacos has
// pushed the change, so for a second or two they still dial this instance and
// get connection errors, which shows up as a burst of failures on every
// rolling deploy. Waiting after the deregistration lets that traffic finish
// normally.
type delayedRegistry struct {
	registry.Registry
	wait time.Duration
}

func (d *delayedRegistry) Deregister(info *registry.Info) error {
	err := d.Registry.Deregister(info)
	if d.wait > 0 {
		zlog.Info("deregistered; still serving while callers refresh their instance lists", zlog.Dur("wait", d.wait))
		time.Sleep(d.wait)
	}
	return err
}

// ShutdownStage orders teardown so producers of work stop before the resources
// they depend on close.
type ShutdownStage int

const (
	// StageIngress stops external entry points (such as the callback listener)
	// once the main server has stopped accepting traffic.
	StageIngress ShutdownStage = iota
	// StageWorkers stops background loops that produce work (Kafka consumers,
	// delayed-task scheduler, outbox relay) and waits for in-flight runs.
	StageWorkers
	// StageService runs cleanup registered by the service itself (OnShutdown).
	StageService
	// StageInfra closes framework infrastructure (Kafka client, ID lease,
	// StarRocks, Redis, MySQL, metrics listener, tracing exporter).
	StageInfra
)

var (
	hooksMu             sync.Mutex
	hooks               []namedHook
	shutdownHookTimeout = 10 * time.Second
	shutdownTotalBudget = 25 * time.Second
)

type namedHook struct {
	stage ShutdownStage
	name  string
	fn    func() error
}

// OnShutdown registers cleanup for resources the service owns (NATS, caches,
// background goroutines, ...). Hooks run in StageService (reverse registration
// order) after ingress and framework background workers have stopped and
// before framework databases, Redis, Kafka, and tracing close.
//
// Do not use Kitex's server.RegisterShutdownHook for this: those hooks run
// before deregistration, while requests are still being served.
func OnShutdown(name string, fn func() error) {
	OnShutdownStage(StageService, name, fn)
}

// OnShutdownStage registers a shutdown hook in an explicit teardown stage.
// Within a stage, hooks run in reverse registration order.
func OnShutdownStage(stage ShutdownStage, name string, fn func() error) {
	hooksMu.Lock()
	defer hooksMu.Unlock()
	hooks = append(hooks, namedHook{stage: stage, name: name, fn: fn})
}

// orderedHooks returns list ordered by stage (StageIngress -> StageInfra) and
// reverse registration order within each stage.
func orderedHooks(list []namedHook) []namedHook {
	out := make([]namedHook, 0, len(list))
	for stage := StageIngress; stage <= StageInfra; stage++ {
		for i := len(list) - 1; i >= 0; i-- {
			if list[i].stage == stage {
				out = append(out, list[i])
			}
		}
	}
	return out
}

// RunShutdownHooks runs every registered hook in stage order even if an
// earlier one fails, panics, or hangs past its timeout budget.
func RunShutdownHooks() {
	hooksMu.Lock()
	raw := hooks
	hooks = nil
	perHook := shutdownHookTimeout
	total := shutdownTotalBudget
	hooksMu.Unlock()

	list := orderedHooks(raw)
	if len(list) == 0 {
		return
	}
	deadline := time.Now().Add(total)
	for _, h := range list {
		budget := perHook
		if total > 0 {
			if rem := time.Until(deadline); rem < budget {
				budget = max(rem, time.Second)
			}
		}
		runOneHook(h, budget)
	}
}

func runOneHook(h namedHook, budget time.Duration) {
	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				zlog.Error("shutdown hook panicked", zlog.Str("hook", h.name), zlog.Any("panic", r))
			}
		}()
		if err := h.fn(); err != nil {
			zlog.Error("shutdown hook failed", zlog.Str("hook", h.name), zlog.Err(err))
			return
		}
		zlog.Info("shutdown hook done", zlog.Str("hook", h.name), zlog.Dur("took", time.Since(start).Round(time.Millisecond)))
	}()
	if budget <= 0 {
		<-done
		return
	}
	t := time.NewTimer(budget)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		zlog.Error("shutdown hook timed out; continuing", zlog.Str("hook", h.name), zlog.Dur("timeout", budget))
	}
}

// SignalContext returns a context cancelled on SIGINT, SIGTERM, or (when not
// ignored by the parent process, e.g. under nohup) SIGHUP. Once triggered, it
// automatically unregisters the signal handler so a second Ctrl-C terminates
// the process immediately.
func SignalContext(parent context.Context) (context.Context, context.CancelFunc) {
	sigs := []os.Signal{syscall.SIGINT, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) {
		sigs = append(sigs, syscall.SIGHUP)
	}
	ctx, stop := signal.NotifyContext(parent, sigs...)
	go func() {
		<-ctx.Done()
		stop()
	}()
	return ctx, stop
}

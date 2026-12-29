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
	wait   time.Duration
	health *Health
}

// Register announces the instance and marks it ready once Kitex is listening
// and the registration has succeeded.
func (d *delayedRegistry) Register(info *registry.Info) error {
	if err := d.Registry.Register(info); err != nil {
		return err
	}
	if d.health != nil {
		d.health.MarkReady()
		d.health.stopIfSignalledDuringStart()
	}
	return nil
}

// stopIfSignalledDuringStart stops the RPC server when a termination signal
// reached the observer before Kitex subscribed to signals itself. Kitex
// holds its lock while registering, so the stop runs separately.
func (h *Health) stopIfSignalledDuringStart() {
	h.mu.Lock()
	svr, received := h.rpcServer, h.signalReceived
	h.mu.Unlock()
	if svr != nil && received {
		go func() {
			if err := svr.Stop(); err != nil {
				zlog.Error("cannot stop server", zlog.Err(err))
			}
		}()
	}
}

func (d *delayedRegistry) Deregister(info *registry.Info) error {
	if d.health != nil {
		d.health.BeginShutdown()
	}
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
	stage       ShutdownStage
	name        string
	fn          func() error
	fnCtx       func(context.Context) error // receives the time this hook has
	timeout     func() time.Duration        // desired budget of a context-aware hook
	last        bool                        // the probe listener closes after all other hooks
	beforeInfra bool                        // flush buffers before any infrastructure closes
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
		if stage == StageInfra {
			for i := len(list) - 1; i >= 0; i-- {
				if list[i].stage == stage && list[i].beforeInfra && !list[i].last {
					out = append(out, list[i])
				}
			}
		}
		for i := len(list) - 1; i >= 0; i-- {
			if list[i].stage == stage && !list[i].last && !(stage == StageInfra && list[i].beforeInfra) {
				out = append(out, list[i])
			}
		}
	}
	for i := len(list) - 1; i >= 0; i-- {
		if list[i].last {
			out = append(out, list[i])
		}
	}
	return out
}

// RunShutdownHooks runs every registered hook in stage order even if an
// earlier one fails, panics, or hangs past its timeout budget.
func RunShutdownHooks() {
	h := currentHealth.Load()
	if h != nil {
		h.BeginShutdown()
		defer h.stopped()
	}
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
		if h.timeout != nil && budget > 0 {
			// A longer configured flush timeout extends this hook, leaving
			// a fifth of the remaining time for the infrastructure after it.
			if want := h.timeout(); want > budget {
				if total > 0 {
					rem := time.Until(deadline)
					want = min(want, rem-rem/5)
				}
				budget = max(budget, want)
			}
		}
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
	fn := h.fn
	if h.fnCtx != nil {
		ctx := context.Background()
		if budget > 0 {
			// Let the hook return its own error before the outer timer fires.
			margin := min(200*time.Millisecond, budget/10)
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, budget-margin)
			defer cancel()
		}
		fn = func() error { return h.fnCtx(ctx) }
	}
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				zlog.Error("shutdown hook panicked", zlog.Str("hook", h.name), zlog.Any("panic", r))
			}
		}()
		if err := fn(); err != nil {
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
	return signalContext(parent, nil)
}

// signalContext calls onSignal, when set, before cancelling the context on a
// termination signal. Cancelling it explicitly does not call onSignal.
func signalContext(parent context.Context, onSignal func()) (context.Context, context.CancelFunc) {
	sigs := []os.Signal{syscall.SIGINT, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) {
		sigs = append(sigs, syscall.SIGHUP)
	}
	if onSignal == nil {
		ctx, stop := signal.NotifyContext(parent, sigs...)
		go func() {
			<-ctx.Done()
			stop()
		}()
		return ctx, stop
	}

	ctx, cancel := context.WithCancel(parent)
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, sigs...)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer signal.Stop(ch)
		select {
		case <-ch:
			onSignal()
			signal.Stop(ch)
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		signal.Stop(ch)
		cancel()
		// A signal delivered just before the handoff must not be lost, and
		// there are two places it can be. The goroutine may have taken it out
		// of ch and not have called onSignal yet: wait for the goroutine, or
		// the caller that asks "was there a signal?" right after this returns
		// is told no, starts the server, and the signal is gone (Kitex never
		// sees it, the instance never becomes ready and never stops). Or it
		// is still in ch, when the goroutine left through ctx.Done.
		<-done
		select {
		case <-ch:
			onSignal()
		default:
		}
	}
}

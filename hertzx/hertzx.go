// Package hertzx starts an API service (HTTP, CloudWeGo Hertz) the way kitexx
// starts an RPC service: the same configuration, the same logger, the same
// rules for Nacos, the same stop.
//
//	var cfg app.Config                       // embeds hertzx.Config
//	config.LoadDefault(&cfg)
//	h, err := hertzx.New(cfg.Config)         // logger, listener, request log, recovery
//	app.Setup(&cfg, h)                       // the service: RPC clients, middleware
//	router.GeneratedRegister(h)              // the routes hz generated from the IDL
//	err = hertzx.Run(h, cfg.Config)          // serve until SIGINT/SIGTERM, stop gracefully
package hertzx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	hconfig "github.com/cloudwego/hertz/pkg/common/config"
	"github.com/hertz-contrib/cors"

	"github.com/devkit-infra/devkit-common/devroute"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/otelx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// Config is the configuration of an RPC service, key for key: service, nacos,
// log, shutdown and the rest mean the same, conf/*.yaml look the same, and
// kitexx.ClientOptions(cfg) is how an API service calls the RPC services
// behind it.
type Config = kitexx.Config

// TraceHeader carries the trace_id of a request: taken from the request when
// the caller sends one that looks like an id, always set on the response.
const TraceHeader = "X-Trace-Id"

var runtimes sync.Map // *server.Hertz -> *kitexx.Runtime

// OnShutdown registers cleanup that runs once the server has stopped
// completely; it is kitexx.OnShutdown.
func OnShutdown(name string, fn func() error) { kitexx.OnShutdown(name, fn) }

// New returns a Hertz server that listens on service.addr, traces and logs
// every request with a trace_id and turns a panic in a handler into a record
// and a 500. rt comes from kitexx.NewRuntime, which installed the logger and
// tracing and opened what the configuration enables. New refuses, before
// anything is started, what kitexx.Options refuses: a Nacos that cannot be
// reached or does not accept the account, a laptop that would register in a
// Nacos other people use.
func New(rt *kitexx.Runtime, opts ...hconfig.Option) (*server.Hertz, error) {
	cfg := rt.Config
	bridgeHlog(zlog.Default())
	addr, err := kitexx.ListenAddr(cfg.Service.Addr)
	if err != nil {
		return nil, err
	}
	if !cfg.RegistryDisabled {
		if _, _, err := kitexx.Registration(cfg, addr.Port); err != nil {
			return nil, err
		}
	}
	base := []hconfig.Option{
		server.WithHostPorts(addr.String()),
		server.WithExitWaitTime(kitexx.DrainTimeout(cfg)),
		// guard.max_body_bytes: a bigger body is 413 before it is read.
		server.WithMaxRequestBodySize(cfg.Guard.MaxBody()),
		// Hertz prints the routes as debug records of its own; one per route
		// at every start is noise next to the request log.
		server.WithDisablePrintRoute(true),
	}
	if d := cfg.Guard.ReadTimeout.Or(0); d > 0 {
		base = append(base, server.WithReadTimeout(d))
	}
	all := append(base, opts...)
	h := server.New(all...)
	runtimes.Store(h, rt)
	// Before any middleware: probes bypass login, rate limits, tenant and
	// client checks, including middleware the service adds later.
	registerProbes(h, rt.Health())
	trusted, err := cfg.Client.Trusted()
	if err != nil {
		return nil, err
	}
	edges, err := cfg.Client.EdgeSet()
	if err != nil {
		return nil, err
	}
	h.SetClientIPFunc(ClientIP(trusted, edges))
	if cfg.Tenant.Dynamic {
		if err := kitexx.CheckTenantRuntime(rt); err != nil {
			return nil, err
		}
		if len(cfg.Tenant.EdgeRoutes) > 0 && !edges.Enabled() {
			return nil, errors.New("hertzx: tenant.edge_routes requires client.edges to be configured")
		}
		// Before CORS: an unknown domain is refused whatever the method.
		h.Use(tenantMiddleware(rt, trusted, edges))
	}
	// CORS first: a preflight is answered before the login check sees it.
	if cfg.CORS.Enabled {
		h.Use(corsMiddleware(cfg.CORS, rt))
		zlog.Info("cors on", zlog.Any("allowed_origins", cfg.CORS.AllowedOrigins), zlog.Bool("allow_tenant_domains", cfg.CORS.AllowTenantDomains))
	}
	h.Use(Tracing(), DevTag(cfg.DevRoute), Metrics(), RequestLog(), Recovery())
	// The edges after the request log (a refusal is a record) and before
	// the guard (a request from an edge is counted by its real address).
	if edges.Enabled() {
		h.Use(Edge(trusted, edges))
		zlog.Info("edges on", zlog.Any("edges", edges.Names()), zlog.Any("required", edges.Required), zlog.Str("key_header", edges.KeyHeader), zlog.Str("ip_header", edges.IPHeader))
	}
	// The guard after the request log, so a refused request is a record
	// too; before the login check, so guessing passwords is limited.
	debug := time.Duration(0)
	if cfg.DevRoute.Enabled() {
		debug = cfg.DevRoute.Timeout()
	}
	h.Use(Guard(h, cfg.Guard, rt.Redis, cfg.Service.Name, debug))
	// after the rate limit, so a client without the header is still counted
	h.Use(Client(cfg.Client))
	if cfg.Client.Device.Enabled() {
		zlog.Info("client device on", zlog.Any("types", cfg.Client.Device.Types), zlog.Any("required", cfg.Client.Device.Required))
	}
	// after the guard's body limit: the request_id of the body, for the RPC calls
	h.Use(RequestID())
	zlog.Info("guard on", zlog.Int("max_body_bytes", int64(cfg.Guard.MaxBody())), zlog.Dur("timeout", cfg.Guard.RequestTimeout()), zlog.Str("rate_per_ip", cfg.Guard.PerIP().String()))
	return h, nil
}

// CORS is the middleware of the `cors:` section: the listed origins may
// call every route with POST, GET or OPTIONS and the headers a client of
// ours sends; the page can read x-trace-id. A browser request from an origin
// not in the list is refused with 403 (requests without an Origin header,
// such as curl or a mobile app, are not affected).
func CORS(cfg kitexx.CORSConfig) app.HandlerFunc {
	return corsMiddleware(cfg, nil)
}

func corsMiddleware(cfg kitexx.CORSConfig, rt *kitexx.Runtime) app.HandlerFunc {
	cc := cors.Config{
		AllowMethods: []string{"GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"},
		// the client's device headers (Client middleware, v0.56.0) are custom headers: a browser
		// front end sends them only when the preflight lists them (found on 2026-10-19: web-admin
		// could not log in once it sent X-Device-Id)
		AllowHeaders:     []string{"Authorization", "Content-Type", "X-Request-Id", devroute.HeaderKey, DeviceHeader, DeviceIDHeader},
		ExposeHeaders:    []string{"x-trace-id"},
		AllowCredentials: false,
		MaxAge:           12 * time.Hour,
	}
	if cfg.AllowTenantDomains && rt != nil && rt.Config.Tenant.Dynamic {
		allowed := slices.Clone(cfg.AllowedOrigins)
		cc.AllowOriginFunc = func(origin string) bool {
			if slices.Contains(allowed, origin) {
				return true
			}
			return isAllowedTenantOrigin(rt, origin)
		}
	} else {
		cc.AllowOrigins = cfg.AllowedOrigins
	}
	return cors.New(cc)
}

func isAllowedTenantOrigin(rt *kitexx.Runtime, origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	if u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return false
	}
	return rt.IsAllowedOriginHost(u.Host)
}

// Serve starts any registered Runtime starters and Kafka consumers (outside
// takeover mode), serves HTTP until SIGINT, SIGTERM or (unless ignored) SIGHUP,
// and shuts down in staged order.
func Serve(h *server.Hertz, rt *kitexx.Runtime) error {
	var cfg Config
	if rt != nil {
		cfg = rt.Config
	}
	stop := notifyStopSignals()
	defer signal.Stop(stop)
	return runWithRuntime(h, rt, cfg, stop)
}

// Run serves until SIGINT, SIGTERM or (unless ignored) SIGHUP and then stops in
// the order that loses no request: leave Nacos, keep serving for
// shutdown.deregister_wait while callers and gateways notice, close the
// listener, give requests in progress up to shutdown.drain_timeout, run the
// OnShutdown hooks. When h was created by New(rt), Run automatically uses rt so
// takeover settings, OnStart components, and Kafka consumers run identically to
// Serve(h, rt).
func Run(h *server.Hertz, cfg Config) error {
	stop := notifyStopSignals()
	defer signal.Stop(stop)
	return run(h, cfg, stop)
}

func notifyStopSignals() chan os.Signal {
	stop := make(chan os.Signal, 1)
	sigs := []os.Signal{syscall.SIGINT, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) {
		sigs = append(sigs, syscall.SIGHUP)
	}
	signal.Notify(stop, sigs...)
	return stop
}

func run(h *server.Hertz, cfg Config, stop <-chan os.Signal) error {
	var rt *kitexx.Runtime
	if v, ok := runtimes.Load(h); ok {
		rt, _ = v.(*kitexx.Runtime)
	}
	return runWithRuntime(h, rt, cfg, stop)
}

func runWithRuntime(h *server.Hertz, rt *kitexx.Runtime, cfg Config, stop <-chan os.Signal) error {
	defer zlog.Sync()
	if rt != nil {
		cfg = rt.Config
		defer runtimes.Delete(h)
	}
	health := rt.Health()
	if _, ok := runtimes.Load(h); !ok {
		registerProbes(h, health)
	}
	stop, stopRelay := relayStop(stop, health)
	defer stopRelay()
	teardown := func() {
		health.BeginShutdown()
		kitexx.RunShutdownHooks()
		nacosx.CloseShared()
	}
	addr, err := kitexx.ListenAddr(cfg.Service.Addr)
	if err != nil {
		teardown()
		return err
	}
	zlog.Info("server starting", zlog.Str("addr", addr.String()), zlog.Str("kind", "http"), zlog.Bool("registry", !cfg.RegistryDisabled))

	// The dependency gate (kitexx/idldeps.go): the RPC services this gateway
	// calls must be there, at the IDL generation this release was built
	// against, before it listens; until then the deployment's startupProbe
	// fails and the old pods keep serving.
	gateCtx, gateCancel := context.WithCancel(context.Background())
	gateDone := make(chan struct{})
	earlySig := make(chan os.Signal, 1)
	go func() {
		select {
		case s, ok := <-stop:
			if ok {
				earlySig <- s
				gateCancel()
			}
		case <-gateDone:
		}
	}()
	gateErr := kitexx.WaitIDLDepsContext(gateCtx, cfg)
	close(gateDone)
	gateCancel()
	if gateErr != nil {
		teardown()
		zlog.Error("server stopped with error", zlog.Err(gateErr))
		return gateErr
	}
	select {
	case sig := <-earlySig:
		zlog.Info("stopping before listening", zlog.Str("signal", sig.String()))
		teardown()
		return nil
	default:
	}

	// Hertz panics, with a goroutine dump, when the port is taken. Two services
	// of a project on the same port is the most likely mistake on a developer's
	// machine, so it gets a sentence instead.
	if l, err := net.Listen("tcp", addr.String()); err != nil {
		err = fmt.Errorf("hertzx: cannot listen on %s: %w. Is another service using the port? Give this one its own service.addr", addr, err)
		teardown()
		zlog.Error("server stopped with error", zlog.Err(err))
		return err
	} else {
		l.Close()
	}

	if rt != nil {
		if err := kitexx.RunStarters(rt); err != nil {
			teardown()
			zlog.Error("server stopped with error", zlog.Err(err))
			return err
		}
		if rt.Kafka != nil && !rt.InTakeover() {
			if err := rt.Kafka.Start(context.Background()); err != nil {
				teardown()
				zlog.Error("server stopped with error", zlog.Err(err))
				return err
			}
		}
	}

	failed := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				failed <- fmt.Errorf("hertzx: the server failed: %v", r)
			}
		}()
		failed <- h.Run()
	}()
	if err := waitListening(addr, failed, 10*time.Second); err != nil {
		teardown()
		zlog.Error("server stopped with error", zlog.Err(err))
		return err
	}

	deregister := func() error { return nil }
	if !cfg.RegistryDisabled {
		cli, advertise, err := kitexx.Registration(cfg, addr.Port)
		if err == nil {
			reg := nacosx.Registration{Service: cfg.Service.Name, Addr: addr.String(), Metadata: kitexx.RegistrationMetadata(map[string]string{"protocol": "http"})}
			if advertise != "" {
				reg.Addr = advertise
			}
			deregister, err = cli.Register(reg)
		}
		if err != nil {
			_ = h.Shutdown(context.Background())
			teardown()
			zlog.Error("server stopped with error", zlog.Err(err))
			return err
		}
	}

	health.MarkReady()

	select {
	case err = <-failed: // the server gave up by itself
	case sig := <-earlySig:
		zlog.Info("stopping", zlog.Str("signal", sig.String()))
	case sig := <-stop:
		zlog.Info("stopping", zlog.Str("signal", sig.String()))
	}
	health.BeginShutdown()
	deregisterAndWait(cfg, deregister, err)
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), kitexx.DrainTimeout(cfg))
		serr := h.Shutdown(ctx)
		if (serr != nil && !errors.Is(serr, context.Canceled)) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			cause := serr
			if cause == nil {
				cause = ctx.Err()
			}
			zlog.Warn("requests were still in progress when the drain timeout ended", zlog.Err(cause))
		}
		cancel()
	}
	teardown()
	if err != nil {
		zlog.Error("server stopped with error", zlog.Err(err))
		return err
	}
	zlog.Info("server stopped")
	return nil
}

// deregisterAndWait keeps a normally stopping server available while callers
// and load balancers remove it, even when Nacos deregistration fails.
func deregisterAndWait(cfg Config, deregister func() error, err error) {
	if derr := deregister(); derr != nil {
		zlog.Warn("could not deregister from Nacos", zlog.Err(derr))
	}
	if wait := kitexx.DeregisterWait(cfg); wait > 0 && err == nil {
		zlog.Info("deregistered; still serving while callers refresh their instance lists", zlog.Dur("wait", wait))
		time.Sleep(wait)
	}
}

// waitListening returns once something accepts connections on addr, or with the
// error the server failed with (the port is taken, for example).
func waitListening(addr *net.TCPAddr, failed <-chan error, limit time.Duration) error {
	host := addr.IP.String()
	if addr.IP == nil || addr.IP.IsUnspecified() {
		host = "127.0.0.1"
	}
	target := net.JoinHostPort(host, fmt.Sprint(addr.Port))
	deadline := time.Now().Add(limit)
	for {
		select {
		case err := <-failed:
			if err == nil {
				err = errors.New("hertzx: the server stopped before it was listening")
			}
			return err
		default:
		}
		if conn, err := net.DialTimeout("tcp", target, 200*time.Millisecond); err == nil {
			conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("hertzx: nothing is listening on %s after %s", target, limit)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// RequestLog logs every request (method, path, status, latency, client) and
// gives the context the logger of the request: what a handler logs with
// zlog.Ctx(ctx) carries trace_id, method and path.
//
// The trace_id is the id of the trace Tracing put into the context: the
// caller's X-Trace-Id when that is a trace id (32 hex characters), otherwise
// a new one. With tracing off it is the X-Trace-Id when that looks like an id
// at all, otherwise a new one. It is put into the context the way kitexx does,
// so the RPC clients a handler calls with that context pass it on, and it is
// set on the response, so whoever reports a problem can say which request.
// 5xx is an error record, 4xx a warning.
func RequestLog() app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		start := time.Now()
		traceID := otelx.TraceID(ctx)
		if traceID == "" {
			traceID = string(c.GetHeader(TraceHeader))
			if !looksLikeID(traceID) {
				traceID = kitexx.NewTraceID()
			}
		}
		c.Response.Header.Set(TraceHeader, traceID)
		ctx = metainfo.WithPersistentValue(ctx, kitexx.TraceIDKey, traceID)
		ctx = zlog.CtxWith(ctx, zlog.Str("trace_id", traceID),
			zlog.Str("method", string(c.Method())), zlog.Str("path", string(c.Path())))
		if tag := devroute.TagString(ctx); tag != "" {
			ctx = zlog.CtxWith(ctx, zlog.Str("dev_tag", tag))
		}

		c.Next(ctx)

		status := c.Response.StatusCode()
		fields := []zlog.Field{zlog.Int("status", status), zlog.Dur("latency", time.Since(start)), zlog.Str("client", c.ClientIP())}
		if d := c.GetString(deviceCtxKey); d != "" {
			fields = append(fields, zlog.Str("device", d))
		}
		if e := c.GetString(edgeNameCtxKey); e != "" {
			fields = append(fields, zlog.Str("edge", e))
		}
		switch {
		case status >= 500:
			zlog.Ctx(ctx).Error("http", fields...)
		case status >= 400:
			zlog.Ctx(ctx).Warn("http", fields...)
		default:
			zlog.Ctx(ctx).Info("http", fields...)
		}
	}
}

// looksLikeID keeps what comes from outside out of the log unless it is what a
// trace id is made of: 8 to 64 letters, digits, '-' or '_'.
func looksLikeID(s string) bool {
	if len(s) < 8 || len(s) > 64 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// Recovery turns a panic in a handler into one error record, with the stack in
// "panic_stack", and a 500 without a body. It comes after RequestLog, so the
// record has the trace_id and the request is still logged, as a 500.
func Recovery() app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		defer func() {
			if r := recover(); r != nil {
				zlog.Ctx(ctx).Error("panic in handler", zlog.Any("panic", r), zlog.Str("panic_stack", string(debug.Stack())))
				c.AbortWithStatus(500)
			}
		}()
		c.Next(ctx)
	}
}

// DevTag reads X-Dev-Tag and, when tagged routing is on and the value is
// well formed, puts the tags into the context as the persistent metainfo
// value every RPC of this request carries (package devroute). Off, or
// malformed, the header is ignored. [takeover]
func DevTag(cfg devroute.Config) app.HandlerFunc {
	if !cfg.Enabled() {
		return func(ctx context.Context, c *app.RequestContext) { c.Next(ctx) }
	}
	timeout := cfg.Timeout()
	return func(ctx context.Context, c *app.RequestContext) {
		if tags, ok := devroute.Parse(string(c.GetHeader(devroute.HeaderKey))); ok {
			ctx = kitexx.WithDebugTimeout(devroute.WithTags(ctx, tags), timeout)
		}
		c.Next(ctx)
	}
}

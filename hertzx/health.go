package hertzx

import (
	"context"
	"os"
	"sync"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"

	"github.com/devkit-infra/devkit-common/kitexx"
)

// registerProbes mounts the probes without the gateway's middleware: kubelet
// and load balancers send neither credentials nor tenant or device headers.
// New mounts these before the service registers its routes, so a service
// cannot register its own routes on the same paths afterwards. Only when a
// service builds its own Hertz engine and passes it directly to Run or Serve
// are the routes it registered itself kept.
func registerProbes(h *server.Hertz, health *kitexx.Health) {
	existing := map[string]bool{}
	for _, r := range h.Routes() {
		existing[r.Method+" "+r.Path] = true
	}
	saved := h.Handlers
	h.Handlers = nil
	defer func() { h.Handlers = saved }()

	mount := func(path string, probe func(context.Context) kitexx.ProbeResponse) {
		handler := func(ctx context.Context, c *app.RequestContext) {
			p := probe(ctx)
			c.Response.Header.Set("Cache-Control", "no-store")
			body := p.Body
			if string(c.Method()) == "HEAD" {
				body = nil
			}
			c.Data(p.Code, p.ContentType, body)
		}
		for _, method := range []string{"GET", "HEAD"} {
			if !existing[method+" "+path] {
				h.Handle(method, path, Recovery(), handler)
			}
		}
	}
	mount("/healthz", func(context.Context) kitexx.ProbeResponse { return health.Live() })
	mount("/readyz", health.Check)
}

// isProbeRequest reports whether the request is a read of a probe endpoint.
func isProbeRequest(c *app.RequestContext) bool {
	method := string(c.Method())
	if method != "GET" && method != "HEAD" {
		return false
	}
	p := string(c.Path())
	return p == "/healthz" || p == "/readyz"
}

// relayStop marks the instance draining as soon as a termination signal
// arrives, even while the server is still starting or registering, and then
// forwards the signal to the server loop.
func relayStop(stop <-chan os.Signal, health *kitexx.Health) (<-chan os.Signal, func()) {
	out := make(chan os.Signal, 1)
	done := make(chan struct{})
	go func() {
		select {
		case s, ok := <-stop:
			health.BeginShutdown()
			if !ok {
				close(out)
				return
			}
			out <- s
		case <-done:
		}
	}()
	var once sync.Once
	return out, func() { once.Do(func() { close(done) }) }
}

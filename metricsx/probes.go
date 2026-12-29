package metricsx

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
)

type probeHandlers struct {
	live  http.Handler
	ready http.Handler
}

var probes atomic.Pointer[probeHandlers]

// SetProbeHandlers installs the liveness and readiness handlers of the
// metrics listener, including listeners that are already serving. kitexx
// installs them when it creates a Runtime; metricsx itself knows nothing
// about the service's dependencies. Passing nil restores the defaults:
// /healthz answers 200 and /readyz answers 503.
func SetProbeHandlers(live, ready http.Handler) {
	if live == nil && ready == nil {
		probes.Store(nil)
		return
	}
	probes.Store(&probeHandlers{live: live, ready: ready})
}

func serveLive(w http.ResponseWriter, r *http.Request) {
	if p := probes.Load(); p != nil && p.live != nil {
		p.live.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte("ok"))
	}
}

func serveReady(w http.ResponseWriter, r *http.Request) {
	if p := probes.Load(); p != nil && p.ready != nil {
		p.ready.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusServiceUnavailable)
	if r.Method != http.MethodHead {
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "starting"})
	}
}

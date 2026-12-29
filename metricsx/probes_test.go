package metricsx

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDefaultProbesGetAndHead(t *testing.T) {
	previous := probes.Load()
	probes.Store(nil)
	t.Cleanup(func() { probes.Store(previous) })

	for _, tc := range []struct {
		name        string
		handler     http.HandlerFunc
		code        int
		contentType string
		body        string
	}{
		{"live", serveLive, http.StatusOK, "text/plain; charset=utf-8", "ok"},
		{"ready", serveReady, http.StatusServiceUnavailable, "application/json", "{\"status\":\"starting\"}\n"},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			w := httptest.NewRecorder()
			tc.handler(w, httptest.NewRequest(method, "/", nil))
			want := tc.body
			if method == http.MethodHead {
				want = ""
			}
			if w.Code != tc.code || w.Body.String() != want {
				t.Errorf("%s %s: code=%d body=%q", method, tc.name, w.Code, w.Body.String())
			}
			if got := w.Header().Get("Content-Type"); got != tc.contentType {
				t.Errorf("%s %s: Content-Type=%q", method, tc.name, got)
			}
			if got := w.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("%s %s: Cache-Control=%q", method, tc.name, got)
			}
		}
	}
}

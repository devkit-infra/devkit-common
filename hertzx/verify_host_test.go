package hertzx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/ut"

	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/verifyx"
)

func TestVerificationHostWithDynamicTenants(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "local.yaml"), []byte(gatewayTenants), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONF_DIR", dir)
	rt := healthRuntime(t, func(cfg *Config) { cfg.Tenant.Dynamic = true })
	h, err := New(rt)
	if err != nil {
		t.Fatal(err)
	}
	h.GET("/ping", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, kitexx.TenantID(ctx))
	})

	// Forward verification requests through the actual tenant middleware.
	requests := make(chan *http.Request)
	responses := make(chan *ut.ResponseRecorder)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r
		res := <-responses
		w.WriteHeader(res.Code)
		_, _ = w.Write(res.Body.Bytes())
	}))
	defer srv.Close()

	t.Setenv(verifyx.BaseURLEnv, srv.URL)
	for _, tc := range []struct {
		host string
		want string
	}{
		{"", ""},
		{"a.example.com", "tenant_a"},
		{"b.example.com", "tenant_b"},
		{"unknown.example.com", ""},
	} {
		t.Setenv(verifyx.HostEnv, tc.host)
		type result struct {
			body []byte
			err  error
		}
		done := make(chan result, 1)
		g := verifyx.NewGateway("")
		go func() {
			b, err := g.Get(context.Background(), "/ping")
			done <- result{b, err}
		}()
		r := <-requests
		res := ut.PerformRequest(h.Engine, "GET", r.URL.Path, nil, ut.Header{Key: "Host", Value: r.Host})
		responses <- res
		got := <-done
		if tc.want == "" {
			if got.err == nil || !strings.Contains(got.err.Error(), "HTTP 403") {
				t.Errorf("host %q: got %s, %v; want 403", tc.host, got.body, got.err)
			}
		} else if got.err != nil || string(got.body) != tc.want {
			t.Errorf("host %q: got %s, %v; want %s", tc.host, got.body, got.err, tc.want)
		}
	}
}

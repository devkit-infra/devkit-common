package verifyx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestGatewayVerificationHost(t *testing.T) {
	var mu sync.Mutex
	var hosts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hosts = append(hosts, r.Host)
		mu.Unlock()
		if r.Header.Get("X-Forwarded-Host") != "" {
			t.Error("verification sent X-Forwarded-Host")
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/ping", http.StatusFound)
			return
		}
		w.Write([]byte(`{"code":0}`))
	}))
	defer srv.Close()
	t.Setenv(BaseURLEnv, srv.URL)
	defaultHost := strings.TrimPrefix(srv.URL, "http://")

	for _, configured := range []string{"", "a.example.com", "a.example.com:8443"} {
		t.Run(configured, func(t *testing.T) {
			t.Setenv(HostEnv, configured)
			mu.Lock()
			hosts = nil
			mu.Unlock()
			g := NewGateway("")
			g.Headers = map[string]string{"X-Device-Type": "PC"}
			ctx := context.Background()
			if _, err := g.Get(ctx, "/ping"); err != nil {
				t.Fatal(err)
			}
			if _, err := g.Post(ctx, "/login", map[string]string{}); err != nil {
				t.Fatal(err)
			}
			if _, err := g.Get(ctx, "/redirect"); err != nil {
				t.Fatal(err)
			}
			want := configured
			if want == "" {
				want = defaultHost
			}
			mu.Lock()
			defer mu.Unlock()
			if len(hosts) != 4 {
				t.Fatalf("hosts: %v", hosts)
			}
			for _, h := range hosts {
				if h != want {
					t.Errorf("Host = %q, want %q", h, want)
				}
			}
		})
	}

	t.Run("invalid", func(t *testing.T) {
		t.Setenv(HostEnv, "https://a.example.com/path")
		mu.Lock()
		hosts = nil
		mu.Unlock()
		_, err := NewGateway("").Get(context.Background(), "/ping")
		if err == nil || !strings.Contains(err.Error(), HostEnv) {
			t.Fatalf("invalid host: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(hosts) != 0 {
			t.Errorf("invalid host sent requests: %v", hosts)
		}
	})
}

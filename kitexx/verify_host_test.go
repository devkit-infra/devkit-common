package kitexx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/devkit-infra/devkit-common/verifyx"
)

func TestVerifyPingUsesConfiguredHost(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ping" || r.Host != "a.example.com" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Write([]byte("pong"))
	}))
	defer srv.Close()
	t.Setenv(verifyx.BaseURLEnv, srv.URL)
	t.Setenv(verifyx.HostEnv, "a.example.com")

	rt := &Runtime{Config: Config{RegistryDisabled: true}}
	for _, c := range rt.frameworkChecks() {
		if c.Name == "gateway-ping" {
			if err := c.Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("gateway-ping check missing")
}

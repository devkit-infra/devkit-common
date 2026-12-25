package httpx

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type seen struct {
	auth, sig, ts, custom string
	body                  string
}

func authServer(t *testing.T, tokenFetches *atomic.Int32) (*httptest.Server, *seen) {
	s := &seen{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			tokenFetches.Add(1)
			if r.FormValue("grant_type") != "client_credentials" || r.FormValue("client_id") != "id1" && r.Header.Get("Authorization") == "" {
				w.WriteHeader(401)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"access_token": "tok-123", "token_type": "Bearer", "expires_in": 3600})
			return
		}
		b, _ := io.ReadAll(r.Body)
		s.auth, s.sig, s.ts, s.custom, s.body = r.Header.Get("Authorization"), r.Header.Get("X-Signature"), r.Header.Get("X-Timestamp"), r.Header.Get("X-Vendor-Sig"), string(b)
		w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	return srv, s
}

func TestAuthSchemes(t *testing.T) {
	zlogtest.Capture(t)
	var fetches atomic.Int32
	srv, s := authServer(t, &fetches)
	ctx := context.Background()

	c, err := New("b", Provider{BaseURL: srv.URL, Auth: Auth{Type: "bearer", Token: "abc"}})
	if err != nil {
		t.Fatal(err)
	}
	c.GetJSON(ctx, "/x", nil)
	if s.auth != "Bearer abc" {
		t.Errorf("bearer: %q", s.auth)
	}

	c, _ = New("ba", Provider{BaseURL: srv.URL, Auth: Auth{Type: "basic", Username: "u", Password: "p"}})
	c.GetJSON(ctx, "/x", nil)
	if s.auth != "Basic dTpw" {
		t.Errorf("basic: %q", s.auth)
	}

	c, _ = New("h", Provider{BaseURL: srv.URL, Auth: Auth{Type: "hmac-sha256", Secret: "k"}})
	c.PostJSON(ctx, "/pay", map[string]int{"amount": 1}, nil)
	mac := hmac.New(sha256.New, []byte("k"))
	mac.Write([]byte("POST\n/pay\n" + s.ts + "\n" + s.body))
	if s.ts == "" || s.sig != hex.EncodeToString(mac.Sum(nil)) || s.body != `{"amount":1}` {
		t.Errorf("hmac: sig=%q ts=%q body=%q", s.sig, s.ts, s.body)
	}

	c, _ = New("o", Provider{BaseURL: srv.URL, Auth: Auth{Type: "oauth2", TokenURL: srv.URL + "/oauth/token", ClientID: "id1", ClientSecret: "sec"}})
	c.GetJSON(ctx, "/x", nil)
	c.GetJSON(ctx, "/x", nil)
	if s.auth != "Bearer tok-123" || fetches.Load() != 1 {
		t.Errorf("oauth2: auth=%q token fetches=%d (cached after the first)", s.auth, fetches.Load())
	}

	c, _ = New("cu", Provider{BaseURL: srv.URL, Auth: Auth{Type: "custom"}})
	if err := c.GetJSON(ctx, "/x", nil); !errors.Is(err, ErrNoSigner) {
		t.Errorf("custom without signer: %v", err)
	}
	c.UseSigner(SignerFunc(func(req *http.Request, body []byte) error {
		req.Header.Set("X-Vendor-Sig", "sig("+req.Method+":"+string(body)+")")
		return nil
	}))
	c.PostJSON(ctx, "/x", map[string]string{"a": "b"}, nil)
	if s.custom != `sig(POST:{"a":"b"})` || s.body != `{"a":"b"}` {
		t.Errorf("custom signer: %q body=%q", s.custom, s.body)
	}

	for _, bad := range []Auth{
		{Type: "bearer"},
		{Type: "basic", Username: "u"},
		{Type: "hmac-sha256"},
		{Type: "oauth2", TokenURL: "x"},
		{Type: "oauth2", TokenURL: "not-a-url", ClientID: "id1", ClientSecret: "sec"},
		{Type: "magic"},
		{Type: "hmac-sha256", Secret: "k", Encoding: "b32"},
		{Type: "", Token: "forgotten-type"},
		{Type: "custom", Secret: "unused"},
	} {
		if err := bad.Validate("v"); err == nil || !strings.Contains(err.Error(), "providers.v.auth") {
			t.Errorf("%+v: %v", bad, err)
		}
	}
}

func TestUseSignerValidation(t *testing.T) {
	zlogtest.Capture(t)
	validSigner := SignerFunc(func(*http.Request, []byte) error { return nil })

	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if r := recover(); r == nil {
				t.Errorf("%s: expected panic", name)
			}
		}()
		fn()
	}

	plain, err := New("plain", Provider{BaseURL: "https://api.vendor.com"})
	if err != nil {
		t.Fatal(err)
	}
	assertPanics("non-custom auth type", func() { plain.UseSigner(validSigner) })

	custom, err := New("custom", Provider{BaseURL: "https://api.vendor.com", Auth: Auth{Type: "custom"}})
	if err != nil {
		t.Fatal(err)
	}
	assertPanics("nil Signer", func() { custom.UseSigner(nil) })
	assertPanics("typed-nil SignerFunc", func() { custom.UseSigner(SignerFunc(nil)) })
}

func TestOAuthTokenTimeoutDeduplicationAndBreaker(t *testing.T) {
	zlogtest.Capture(t)

	// 1. Slow token endpoint: concurrent callers share one in-flight fetch
	// bounded by provider timeout and their own ctx deadlines.
	var tokenHits, apiHits atomic.Int32
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			tokenHits.Add(1)
			select {
			case <-time.After(time.Second):
				w.WriteHeader(http.StatusServiceUnavailable)
			case <-r.Context().Done():
			}
			return
		}
		apiHits.Add(1)
		w.Write([]byte(`{}`))
	}))
	defer slowSrv.Close()

	c, err := New("oa-stall", Provider{
		BaseURL:         slowSrv.URL,
		Timeout:         config.Duration(150 * time.Millisecond),
		Retries:         ptr(0),
		BreakerFailures: ptr(2),
		Auth:            Auth{Type: "oauth2", TokenURL: slowSrv.URL + "/oauth/token", ClientID: "id1", ClientSecret: "s"},
	})
	if err != nil {
		t.Fatal(err)
	}

	const n = 5
	var wg sync.WaitGroup
	took := make([]time.Duration, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			start := time.Now()
			errs[i] = c.GetJSON(ctx, "/x", nil)
			took[i] = time.Since(start)
		}(i)
	}
	wg.Wait()
	for i := range took {
		if errs[i] == nil {
			t.Fatalf("call %d unexpectedly succeeded", i)
		}
		if took[i] > 500*time.Millisecond {
			t.Errorf("call %d took %v, expected <= 500ms", i, took[i])
		}
	}
	if got := tokenHits.Load(); got != 1 {
		t.Errorf("concurrent callers should share 1 token fetch, got %d", got)
	}
	// A second failed token fetch trips BreakerFailures=2; the third call fails fast with ErrCircuitOpen.
	_ = c.GetJSON(context.Background(), "/x", nil)
	if err := c.GetJSON(context.Background(), "/x", nil); !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("expected ErrCircuitOpen after 2 failed token fetches, got %v", err)
	}
	if got := testutil.ToFloat64(metricsx.HTTPClientRejected.WithLabelValues("oa-stall", "circuit_open")); got < 1 {
		t.Errorf("expected circuit_open rejection metric >= 1, got %v", got)
	}

	// 2. One waiter canceling its own context must not cancel a sibling waiter,
	// and an endpoint that requires credentials in form params (401 on Basic) works.
	var formHits atomic.Int32
	sharedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			formHits.Add(1)
			if r.Header.Get("Authorization") != "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			time.Sleep(80 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "tok-form", "token_type": "Bearer", "expires_in": 3600})
			return
		}
		if r.Header.Get("Authorization") != "Bearer tok-form" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	defer sharedSrv.Close()

	c2, err := New("oa-shared", Provider{
		BaseURL: sharedSrv.URL,
		Timeout: config.Duration(time.Second),
		Retries: ptr(0),
		Auth:    Auth{Type: "oauth2", TokenURL: sharedSrv.URL + "/oauth/token", ClientID: "id1", ClientSecret: "s"},
	})
	if err != nil {
		t.Fatal(err)
	}

	shortCtx, cancelShort := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancelShort()
	}()
	var errShort, errLong error
	var wg2 sync.WaitGroup
	wg2.Add(2)
	go func() {
		defer wg2.Done()
		errShort = c2.GetJSON(shortCtx, "/x", nil)
	}()
	go func() {
		defer wg2.Done()
		errLong = c2.GetJSON(context.Background(), "/x", nil)
	}()
	wg2.Wait()
	if !errors.Is(errShort, context.Canceled) {
		t.Errorf("canceled waiter err = %v, want context.Canceled", errShort)
	}
	if errLong != nil {
		t.Errorf("sibling waiter failed when first waiter canceled: %v", errLong)
	}

	// 3. OAuth2 token endpoint is also covered by deny_private_hosts.
	c3, err := New("oa-priv", Provider{
		BaseURL:          "https://api.vendor.com",
		DenyPrivateHosts: true,
		Retries:          ptr(0),
		Auth:             Auth{Type: "oauth2", TokenURL: sharedSrv.URL + "/oauth/token", ClientID: "id1", ClientSecret: "s"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c3.GetJSON(context.Background(), "/x", nil); !errors.Is(err, ErrPrivateHost) {
		t.Errorf("private token endpoint with deny_private_hosts: err = %v, want ErrPrivateHost", err)
	}
}

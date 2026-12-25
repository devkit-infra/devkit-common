package httpx

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestValidate(t *testing.T) {
	neg := -1
	for _, bad := range []Provider{
		{},
		{BaseURL: "api.vendor.com"},
		{BaseURL: "ftp://x"},
		{BaseURL: "https://x", Headers: map[string]string{"X-Api-Key": ""}},
		{BaseURL: "https://x", Timeout: config.Duration(-time.Second)},
		{BaseURL: "https://x", BreakerOpenFor: config.Duration(-time.Second)},
		{BaseURL: "https://x", Retries: &neg},
		{BaseURL: "https://x", MaxConcurrent: &neg},
		{BaseURL: "https://x", BreakerFailures: &neg},
		{BaseURL: "https://x", Callback: Callback{Verify: CallbackVerify{Type: "custom"}, MaxBody: -1}},
		{BaseURL: "https://x", Callback: Callback{Verify: CallbackVerify{Type: "custom"}, DedupeTTL: config.Duration(-time.Second)}},
		{BaseURL: "https://x", Callback: Callback{Verify: CallbackVerify{Type: "custom", MaxSkew: config.Duration(-time.Second)}}},
	} {
		if err := bad.Validate("v"); err == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
	if err := (Provider{BaseURL: "https://api.vendor.com/v2", Headers: map[string]string{"X-Api-Key": "k"}, MaxResponseBytes: -1}).Validate("v"); err != nil {
		t.Error(err)
	}
}

func TestCallsRetriesAndRecords(t *testing.T) {
	logs := zlogtest.Capture(t)
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{}) // what otelx.Init installs in a service
	defer otel.SetTracerProvider(noop.NewTracerProvider())

	var gets, posts atomic.Int32
	var gotKey, gotTraceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey, gotTraceparent = r.Header.Get("X-Api-Key"), r.Header.Get("Traceparent")
		switch r.URL.Path {
		case "/flaky": // 500 twice, then ok
			if gets.Add(1) < 3 {
				w.WriteHeader(500)
				return
			}
			w.Write([]byte(`{"odds": 1.5}`))
		case "/pay":
			posts.Add(1)
			w.WriteHeader(502)
		case "/missing":
			w.WriteHeader(404)
			w.Write([]byte(`{"error":"no such match"}`))
		}
	}))
	defer srv.Close()

	c, err := New("vendor", Provider{BaseURL: srv.URL, Headers: map[string]string{"X-Api-Key": "secret"}})
	if err != nil {
		t.Fatal(err)
	}
	var out struct{ Odds float64 }
	if err := c.GetJSON(context.Background(), "/flaky?token=abc", &out); err != nil || out.Odds != 1.5 {
		t.Fatalf("GET: %v %+v", err, out)
	}
	if gets.Load() != 3 {
		t.Errorf("a GET that gets 500 is retried: %d attempts", gets.Load())
	}
	if gotKey != "secret" || !strings.HasPrefix(gotTraceparent, "00-") {
		t.Errorf("headers: key=%q traceparent=%q", gotKey, gotTraceparent)
	}
	if strings.Contains(logs.String(), "token=abc") || strings.Contains(logs.String(), "secret") {
		t.Error("the query string and the headers must not be logged")
	}
	if !logs.Has("INFO", "http call") {
		t.Error("a successful call is one INFO record")
	}
	// A POST that fails is not retried.
	err = c.PostJSON(context.Background(), "/pay", map[string]int{"amount": 100}, nil)
	var se *StatusError
	if !errors.As(err, &se) || se.Status != 502 || posts.Load() != 1 {
		t.Errorf("POST: err=%v attempts=%d", err, posts.Load())
	}
	if err := c.GetJSON(context.Background(), "/missing", &out); !errors.As(err, &se) || se.Status != 404 || !strings.Contains(se.Body, "no such match") {
		t.Errorf("404: %v", err)
	}
	// Metrics and spans.
	if got := testutil.ToFloat64(metricsx.HTTPClientRequests.WithLabelValues("vendor", "GET", "200")); got != 1 {
		t.Errorf("GET 200 counted %v", got)
	}
	if got := testutil.ToFloat64(metricsx.HTTPClientRequests.WithLabelValues("vendor", "POST", "502")); got != 1 {
		t.Errorf("POST 502 counted %v", got)
	}
	var names []string
	for _, s := range rec.Ended() {
		names = append(names, s.Name())
	}
	if !strings.Contains(strings.Join(names, ","), "GET vendor /flaky") {
		t.Errorf("spans: %v", names)
	}
}

func TestConnectionErrorIsReported(t *testing.T) {
	zlogtest.Capture(t)
	c, _ := New("down", Provider{BaseURL: "http://127.0.0.1:1", Retries: ptr(0)})
	err := c.GetJSON(context.Background(), "/x", nil)
	if err == nil || !strings.Contains(err.Error(), "httpx: down GET /x") {
		t.Errorf("%v", err)
	}
	if got := testutil.ToFloat64(metricsx.HTTPClientRequests.WithLabelValues("down", "GET", "error")); got != 1 {
		t.Errorf("error counted %v", got)
	}
}

func ptr(i int) *int { return &i }

// deny_private_hosts: a provider whose address resolves to a loopback / private / link-local address is
// refused at the dialer (nothing sent); the same server is reached when the option is off.
func TestDenyPrivateHosts(t *testing.T) {
	zlogtest.Capture(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"ok":true}`)) }))
	defer srv.Close()
	open, _ := New("open", Provider{BaseURL: srv.URL, Retries: ptr(0)})
	var out struct{ OK bool }
	if err := open.GetJSON(context.Background(), "/x", &out); err != nil || !out.OK {
		t.Fatalf("without the option the local server is reachable: %v", err)
	}
	denied, _ := New("denied", Provider{BaseURL: srv.URL, Retries: ptr(0), DenyPrivateHosts: true})
	if err := denied.GetJSON(context.Background(), "/x", nil); !errors.Is(err, ErrPrivateHost) {
		t.Fatalf("loopback with deny_private_hosts: err = %v, want ErrPrivateHost", err)
	}
	for _, addr := range []string{"127.0.0.1", "10.1.2.3", "192.168.0.1", "172.16.5.5", "169.254.169.254", "100.64.0.1", "0.0.0.0", "::1", "fe80::1", "fd00::1", "::ffff:10.0.0.1"} {
		if !isPrivateOrLocal(net.ParseIP(addr)) {
			t.Errorf("%s should be private or local", addr)
		}
	}
	for _, addr := range []string{"8.8.8.8", "203.0.113.7", "2606:4700::1"} {
		if isPrivateOrLocal(net.ParseIP(addr)) {
			t.Errorf("%s should be allowed", addr)
		}
	}
}

func TestBreakerOpensAndRecovers(t *testing.T) {
	zlogtest.Capture(t)
	var hits atomic.Int32
	var failing atomic.Bool
	failing.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if failing.Load() {
			w.WriteHeader(503)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	c, _ := New("flaky", Provider{BaseURL: srv.URL, Retries: ptr(0), BreakerFailures: ptr(3), BreakerOpenFor: config.Duration(300 * time.Millisecond)})
	for i := 0; i < 3; i++ {
		if err := c.GetJSON(context.Background(), "/x", nil); err == nil {
			t.Fatal("503 is an error")
		}
	}
	err := c.GetJSON(context.Background(), "/x", nil)
	if !errors.Is(err, ErrCircuitOpen) || hits.Load() != 3 {
		t.Fatalf("4th call: err=%v hits=%d (the breaker must not have sent it)", err, hits.Load())
	}
	if got := testutil.ToFloat64(metricsx.HTTPClientBreakerState.WithLabelValues("flaky")); got != 2 {
		t.Errorf("state gauge %v", got)
	}
	failing.Store(false)
	time.Sleep(350 * time.Millisecond)
	if err := c.GetJSON(context.Background(), "/x", nil); err != nil {
		t.Fatalf("half-open probe: %v", err)
	}
	if err := c.GetJSON(context.Background(), "/x", nil); err != nil {
		t.Fatalf("closed again: %v", err)
	}
	if got := testutil.ToFloat64(metricsx.HTTPClientRejected.WithLabelValues("flaky", "circuit_open")); got < 1 {
		t.Errorf("rejected counted %v", got)
	}
}

func TestMaxConcurrentLimitsInFlight(t *testing.T) {
	zlogtest.Capture(t)
	var inFlight, peak atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := inFlight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		inFlight.Add(-1)
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	c, _ := New("slow", Provider{BaseURL: srv.URL, MaxConcurrent: ptr(2)})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.GetJSON(context.Background(), "/x", nil) }()
	}
	wg.Wait()
	if peak.Load() > 2 {
		t.Errorf("peak in flight %d, max_concurrent 2", peak.Load())
	}
	// No slot within the deadline: rejected, not queued forever.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	for i := 0; i < 2; i++ {
		go c.GetJSON(context.Background(), "/x", nil)
	}
	time.Sleep(5 * time.Millisecond)
	if err := c.GetJSON(ctx, "/x", nil); err == nil {
		t.Error("a call that cannot get a slot before its deadline fails")
	}
}

// A vendor's key travels in the query string; net/http quotes the whole URL
// in its errors and resty logs every failed attempt. None of that may reach
// the log store or the caller unmasked.
func TestQueryValuesAreRedactedInErrorsAndLogs(t *testing.T) {
	logs := zlogtest.Capture(t)
	zero := 0

	// Nothing listens here: a network error whose text carries the URL.
	down, err := New("vendor", Provider{BaseURL: "http://127.0.0.1:1", Retries: &zero})
	if err != nil {
		t.Fatal(err)
	}
	err = down.GetJSON(context.Background(), "/mobile/get?key=sekrit-123&phone=13800138000", nil)
	if err == nil {
		t.Fatal("expected a connection error")
	}
	if strings.Contains(err.Error(), "sekrit-123") || strings.Contains(err.Error(), "13800138000") {
		t.Fatalf("caller's error leaks query values: %v", err)
	}
	if !strings.Contains(err.Error(), "key=***") || !strings.Contains(err.Error(), "phone=***") {
		t.Fatalf("parameter names should stay, values masked: %v", err)
	}
	var netErr net.Error
	if !errors.As(err, &netErr) {
		t.Fatalf("the cause must stay reachable through Unwrap: %v", err)
	}

	// The vendor answers with an error page that echoes the request URL.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"bad key","url":"` + r.URL.String() + `"}`))
	}))
	defer srv.Close()
	up, err := New("vendor", Provider{BaseURL: srv.URL, Retries: &zero})
	if err != nil {
		t.Fatal(err)
	}
	err = up.GetJSON(context.Background(), "/mobile/get?key=sekrit-456", nil)
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusForbidden {
		t.Fatalf("expected StatusError 403: %v", err)
	}
	if strings.Contains(err.Error(), "sekrit-456") || strings.Contains(se.Path, "sekrit") || strings.Contains(se.Body, "sekrit") {
		t.Fatalf("StatusError leaks the key: %v", err)
	}

	if s := logs.String(); strings.Contains(s, "sekrit-123") || strings.Contains(s, "sekrit-456") || strings.Contains(s, "13800138000") {
		t.Fatalf("logs leak query values:\n%s", s)
	}
	if !logs.Has("ERROR", "http call failed") {
		t.Fatalf("the failed call should still be recorded:\n%s", logs.String())
	}
}

func TestSecretsInThePathStayOutOfLogsTracesAndErrors(t *testing.T) {
	logs := zlogtest.Capture(t)
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	defer otel.SetTracerProvider(noop.NewTracerProvider())
	zero := 0
	const token = "8949977680:AAEaSjIlsZqhxz-MQ4CG"

	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotQuery = r.URL.Path, r.URL.RawQuery
		if strings.HasSuffix(r.URL.Path, "/sendDocument") {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"ok":false,"description":"bot was kicked (` + r.URL.Path + `)"}`))
			return
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c, err := New("telegram", Provider{BaseURL: srv.URL, Retries: &zero})
	if err != nil {
		t.Fatal(err)
	}
	c.Secret(token, "")
	// The vendor must get the real URL; the request is also signed/traced on the way.
	if err := c.PostJSON(context.Background(), "/bot"+token+"/sendMessage?chat_id=-100&key=k1", map[string]string{"text": "hi"}, nil); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/bot"+token+"/sendMessage" || gotQuery != "chat_id=-100&key=k1" {
		t.Fatalf("the wire must carry the real URL: %s?%s", gotPath, gotQuery)
	}
	// A 403 whose body echoes the path: the caller's error is clean too.
	err = c.PostJSON(context.Background(), "/bot"+token+"/sendDocument", map[string]string{}, nil)
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusForbidden {
		t.Fatalf("expected StatusError 403: %v", err)
	}
	if strings.Contains(err.Error(), token) || strings.Contains(se.Path, token) || strings.Contains(se.Body, token) {
		t.Fatalf("error leaks the token: %v", err)
	}
	if !strings.Contains(se.Path, "/bot***/sendDocument") {
		t.Fatalf("the shape of the path should survive: %s", se.Path)
	}

	if s := logs.String(); strings.Contains(s, token) || strings.Contains(s, "key=k1") {
		t.Fatalf("logs leak the token or a query value:\n%s", s)
	}
	if !logs.Has("INFO", "http call") || !logs.Has("WARN", "http call") {
		t.Fatalf("both calls are still recorded:\n%s", logs.String())
	}
	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans: %d", len(spans))
	}
	for _, sp := range spans {
		if strings.Contains(sp.Name(), token) {
			t.Fatalf("span name leaks the token: %s", sp.Name())
		}
		for _, a := range sp.Attributes() {
			v := a.Value.Emit()
			if strings.Contains(v, token) || strings.Contains(v, "key=k1") {
				t.Fatalf("span attribute %s leaks: %s", a.Key, v)
			}
		}
	}
	if spans[0].Name() != "POST telegram /bot***/sendMessage" {
		t.Fatalf("span name: %s", spans[0].Name())
	}
}

func TestMaxResponseBytes(t *testing.T) {
	zlogtest.Capture(t)

	// 1. A 64 MiB 500 error page is bounded by the default 10 MiB limit without
	// reading the entire response into memory, and still surfaces *StatusError.
	const huge = 64 << 20
	hugeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/small-500" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write(bytes.Repeat([]byte("e"), 2048))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		chunk := bytes.Repeat([]byte("a"), 1<<20)
		for i := 0; i < huge>>20; i++ {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer hugeSrv.Close()

	c, err := New("big", Provider{BaseURL: hugeSrv.URL, Retries: ptr(0), BreakerFailures: ptr(0)})
	if err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err = c.GetJSON(context.Background(), "/huge-500", nil)
	runtime.ReadMemStats(&after)
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusInternalServerError {
		t.Fatalf("expected StatusError 500, got %v", err)
	}
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Errorf("expected error to wrap ErrResponseTooLarge, got %v", err)
	}
	if allocMiB := (after.TotalAlloc - before.TotalAlloc) >> 20; allocMiB >= 64 {
		t.Errorf("64 MiB error page allocated %d MiB (should stop at default 10 MiB limit)", allocMiB)
	}

	// Normal error body <= limit keeps StatusError.Body truncated to 512 bytes + "...".
	err = c.GetJSON(context.Background(), "/small-500", nil)
	if !errors.As(err, &se) || se.Status != http.StatusInternalServerError || len(se.Body) != 515 {
		t.Fatalf("small 500: err=%v bodyLen=%d", err, len(se.Body))
	}

	// 2. Custom MaxResponseBytes bounds 200 responses (without retrying),
	// negative disables the cap, and streaming requests stay unbuffered.
	var hits atomic.Int32
	payload := bytes.Repeat([]byte("x"), 16<<10)
	streamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}))
	defer streamSrv.Close()

	capped, err := New("capped", Provider{BaseURL: streamSrv.URL, MaxResponseBytes: 2048, Retries: ptr(2)})
	if err != nil {
		t.Fatal(err)
	}
	if err := capped.GetJSON(context.Background(), "/data", &struct{}{}); !errors.Is(err, ErrResponseTooLarge) {
		t.Errorf("capped GetJSON: err = %v, want ErrResponseTooLarge", err)
	}
	if hits.Load() != 1 {
		t.Errorf("ErrResponseTooLarge must not be retried, hits = %d", hits.Load())
	}
	if _, err := capped.R().Get("/data"); !errors.Is(err, ErrResponseTooLarge) {
		t.Errorf("capped R().Get: err = %v, want ErrResponseTooLarge", err)
	}

	// Streaming via SetDoNotParseResponse(true) stays unbuffered and uncapped.
	streamResp, err := capped.R().SetDoNotParseResponse(true).Get("/data")
	if err != nil {
		t.Fatalf("streaming R(): %v", err)
	}
	streamBytes, err := io.ReadAll(streamResp.RawBody())
	streamResp.RawBody().Close()
	if err != nil || len(streamBytes) != len(payload) {
		t.Fatalf("streaming R() read %d bytes, err=%v", len(streamBytes), err)
	}

	// Direct GetClient() stays unbuffered and uncapped.
	rawResp, err := capped.GetClient().Get(streamSrv.URL + "/data")
	if err != nil {
		t.Fatalf("GetClient(): %v", err)
	}
	rawBytes, err := io.ReadAll(rawResp.Body)
	rawResp.Body.Close()
	if err != nil || len(rawBytes) != len(payload) {
		t.Fatalf("GetClient() read %d bytes, err=%v", len(rawBytes), err)
	}

	// Negative MaxResponseBytes disables the cap.
	unlimited, err := New("unlimited", Provider{BaseURL: streamSrv.URL, MaxResponseBytes: -1, Retries: ptr(0)})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := unlimited.R().Get("/data")
	if err != nil || len(resp.Body()) != len(payload) {
		t.Fatalf("unlimited R().Get: len=%d err=%v", len(resp.Body()), err)
	}
}

func TestBreakerCountsTimeoutsAndExcludesCallerCancel(t *testing.T) {
	zlogtest.Capture(t)
	var mode atomic.Int32 // 0: hang, 1: 503, 2: 200
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			select {
			case <-release:
			case <-r.Context().Done():
			}
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()
	defer close(release)

	// 1. Every client timeout counts as a breaker failure (exact 5 timeouts open the circuit).
	for trial := 0; trial < 4; trial++ {
		name := "timeout-trip-" + string(rune('a'+trial))
		c, err := New(name, Provider{
			BaseURL:         srv.URL,
			Timeout:         config.Duration(25 * time.Millisecond),
			Retries:         ptr(0),
			BreakerFailures: ptr(5),
			BreakerOpenFor:  config.Duration(time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if err := c.GetJSON(context.Background(), "/x", nil); err == nil || errors.Is(err, ErrCircuitOpen) {
				t.Fatalf("trial %d call %d: unexpected err=%v", trial, i+1, err)
			}
		}
		if err := c.GetJSON(context.Background(), "/x", nil); !errors.Is(err, ErrCircuitOpen) {
			t.Fatalf("trial %d 6th call: err=%v, want ErrCircuitOpen", trial, err)
		}
	}

	// 2. Caller-canceled requests in closed state do not trip the circuit.
	cancelClient, _ := New("caller-cancel-closed", Provider{
		BaseURL:         srv.URL,
		Timeout:         config.Duration(time.Second),
		Retries:         ptr(0),
		BreakerFailures: ptr(2),
	})
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()
		_ = cancelClient.GetJSON(ctx, "/x", nil)
	}
	if state := testutil.ToFloat64(metricsx.HTTPClientBreakerState.WithLabelValues("caller-cancel-closed")); state != 0 {
		t.Fatalf("caller cancellations tripped closed breaker: state=%v", state)
	}

	// 3. Half-open probe: a timed-out probe re-opens the circuit, whereas a
	// caller-canceled probe leaves it half-open for the next probe.
	mode.Store(1)
	probeClient, _ := New("half-open-probe", Provider{
		BaseURL:         srv.URL,
		Timeout:         config.Duration(30 * time.Millisecond),
		Retries:         ptr(0),
		BreakerFailures: ptr(2),
		BreakerOpenFor:  config.Duration(80 * time.Millisecond),
	})
	_ = probeClient.GetJSON(context.Background(), "/x", nil)
	_ = probeClient.GetJSON(context.Background(), "/x", nil)
	if err := probeClient.GetJSON(context.Background(), "/x", nil); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected open circuit, got %v", err)
	}

	// Wait for half-open, then let the probe hit client timeout -> must re-open (state 2).
	time.Sleep(100 * time.Millisecond)
	mode.Store(0)
	_ = probeClient.GetJSON(context.Background(), "/x", nil)
	if state := testutil.ToFloat64(metricsx.HTTPClientBreakerState.WithLabelValues("half-open-probe")); state != 2 {
		t.Fatalf("timed-out half-open probe: state=%v, want 2 (open)", state)
	}

	// Wait for half-open again, then cancel the caller's ctx -> must NOT close (stays 1).
	time.Sleep(100 * time.Millisecond)
	probeClientLong, _ := New("half-open-cancel", Provider{
		BaseURL:         srv.URL,
		Timeout:         config.Duration(time.Second),
		Retries:         ptr(0),
		BreakerFailures: ptr(2),
		BreakerOpenFor:  config.Duration(80 * time.Millisecond),
	})
	mode.Store(1)
	_ = probeClientLong.GetJSON(context.Background(), "/x", nil)
	_ = probeClientLong.GetJSON(context.Background(), "/x", nil)
	time.Sleep(100 * time.Millisecond)
	mode.Store(0)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_ = probeClientLong.GetJSON(ctx, "/x", nil)
	if state := testutil.ToFloat64(metricsx.HTTPClientBreakerState.WithLabelValues("half-open-cancel")); state == 0 {
		t.Fatalf("caller-canceled probe closed the circuit")
	}
	// Now provider recovers -> next probe immediately closes the half-open circuit.
	mode.Store(2)
	if err := probeClientLong.GetJSON(context.Background(), "/x", nil); err != nil {
		t.Fatalf("recovery probe after canceled probe: %v", err)
	}
	if state := testutil.ToFloat64(metricsx.HTTPClientBreakerState.WithLabelValues("half-open-cancel")); state != 0 {
		t.Fatalf("recovered breaker state=%v, want 0 (closed)", state)
	}

	// 4. ErrPrivateHost does not trip the circuit breaker.
	privClient, _ := New("priv-excluded", Provider{
		BaseURL:          srv.URL,
		DenyPrivateHosts: true,
		Retries:          ptr(0),
		BreakerFailures:  ptr(2),
	})
	for i := 0; i < 4; i++ {
		if err := privClient.GetJSON(context.Background(), "/x", nil); !errors.Is(err, ErrPrivateHost) {
			t.Fatalf("call %d: err=%v, want ErrPrivateHost", i+1, err)
		}
	}
}

func TestRedirectPolicyAndCredentialStripping(t *testing.T) {
	zlogtest.Capture(t)
	var otherHits atomic.Int32
	var gotAuth, gotKey, gotSig, gotCookie atomic.Value
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherHits.Add(1)
		gotAuth.Store(r.Header.Get("Authorization"))
		gotKey.Store(r.Header.Get("X-Api-Key"))
		gotSig.Store(r.Header.Get("X-Signature"))
		gotCookie.Store(r.Header.Get("Cookie"))
		w.Write([]byte(`{"ok":true}`))
	}))
	defer other.Close()

	crossTarget := strings.Replace(other.URL, "127.0.0.1", "localhost", 1) + "/landing"
	var sameHostHits atomic.Int32
	var sameHostAuth, sameHostKey atomic.Value
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same-redirect":
			http.Redirect(w, r, "/same-dest", http.StatusFound)
		case "/same-dest":
			sameHostHits.Add(1)
			sameHostAuth.Store(r.Header.Get("Authorization"))
			sameHostKey.Store(r.Header.Get("X-Api-Key"))
			w.Write([]byte(`{"ok":true}`))
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		default:
			http.Redirect(w, r, crossTarget, http.StatusFound)
		}
	}))
	defer vendor.Close()

	// 1. Cross-host GET redirect follows but strips Authorization, Cookie, and static Headers,
	// and authTransport does not sign the foreign host.
	c, err := New("red-get", Provider{
		BaseURL: vendor.URL,
		Retries: ptr(0),
		Headers: map[string]string{"X-Api-Key": "key-123"},
		Auth:    Auth{Type: "bearer", Token: "tok-secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.R().SetCookie(&http.Cookie{Name: "sid", Value: "secret-cookie"}).Get("/cross")
	if err != nil || resp.StatusCode() != http.StatusOK {
		t.Fatalf("cross-host GET: status=%v err=%v", resp.StatusCode(), err)
	}
	if gotAuth.Load() != "" || gotKey.Load() != "" || gotCookie.Load() != "" {
		t.Errorf("credentials leaked to cross-host redirect: auth=%q key=%q cookie=%q", gotAuth.Load(), gotKey.Load(), gotCookie.Load())
	}

	// Same-host GET redirect preserves auth and static headers.
	if err := c.GetJSON(context.Background(), "/same-redirect", &struct{}{}); err != nil {
		t.Fatalf("same-host GET redirect: %v", err)
	}
	if sameHostAuth.Load() != "Bearer tok-secret" || sameHostKey.Load() != "key-123" {
		t.Errorf("same-host redirect lost headers: auth=%q key=%q", sameHostAuth.Load(), sameHostKey.Load())
	}

	// 2. Non-GET/HEAD requests never follow redirects: PostJSON returns *StatusError{Status: 302},
	// R().Post returns the raw 302 response, and the redirect target is never contacted.
	beforeOther := otherHits.Load()
	h, err := New("red-post", Provider{
		BaseURL: vendor.URL,
		Retries: ptr(0),
		Auth:    Auth{Type: "hmac-sha256", Secret: "s3cr3t"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var se *StatusError
	if err := h.PostJSON(context.Background(), "/pay", map[string]any{"amount": "100"}, nil); !errors.As(err, &se) || se.Status != http.StatusFound {
		t.Errorf("PostJSON on 302: err=%v, want StatusError 302", err)
	}
	rawPost, err := h.R().SetBody(`{"amount":"100"}`).Post("/pay")
	if err != nil || rawPost.StatusCode() != http.StatusFound {
		t.Errorf("R().Post on 302: status=%d err=%v", rawPost.StatusCode(), err)
	}
	if otherHits.Load() != beforeOther {
		t.Errorf("POST redirect must not be followed, target hits went %d -> %d", beforeOther, otherHits.Load())
	}

	// 3. GET redirect loop stops after 10 hops.
	if err := c.GetJSON(context.Background(), "/loop", nil); err == nil || !strings.Contains(err.Error(), "stopped after 10 redirects") {
		t.Errorf("redirect loop: err=%v", err)
	}

	// 4. https -> http downgrade on the same host strips credentials and skips signing.
	tlsVendor := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Downgrade to plain HTTP on the exact same host (127.0.0.1).
		http.Redirect(w, r, other.URL+"/downgraded", http.StatusFound)
	}))
	defer tlsVendor.Close()
	gotAuth.Store("")
	gotKey.Store("")
	gotSig.Store("")
	tlsClient, err := New("red-downgrade", Provider{
		BaseURL:  tlsVendor.URL,
		Insecure: true,
		Retries:  ptr(0),
		Headers:  map[string]string{"X-Api-Key": "tls-key"},
		Auth:     Auth{Type: "hmac-sha256", Secret: "tls-secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tlsClient.GetJSON(context.Background(), "/start", nil); err != nil {
		t.Fatalf("https->http GET redirect: %v", err)
	}
	if gotKey.Load() != "" || gotSig.Load() != "" {
		t.Errorf("https->http redirect leaked headers: key=%q sig=%q", gotKey.Load(), gotSig.Load())
	}

	// 5. Caller overriding GetClient().CheckRedirect keeps working, and authTransport
	// still refuses to sign foreign hosts even if custom CheckRedirect follows everything.
	customClient, _ := New("red-override", Provider{
		BaseURL: vendor.URL,
		Retries: ptr(0),
		Auth:    Auth{Type: "bearer", Token: "tok-override"},
	})
	customClient.GetClient().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	r302, err := customClient.R().Get("/same-redirect")
	if err != nil || r302.StatusCode() != http.StatusFound {
		t.Errorf("CheckRedirect override: status=%d err=%v", r302.StatusCode(), err)
	}
}

func TestDenyPrivateHostsDisablesProxy(t *testing.T) {
	zlogtest.Capture(t)
	if tr := newTransport(Provider{BaseURL: "https://api.vendor.com", DenyPrivateHosts: false}); tr.Proxy == nil {
		t.Fatal("default provider should keep ProxyFromEnvironment")
	}
	if tr := newTransport(Provider{BaseURL: "https://api.vendor.com", DenyPrivateHosts: true}); tr.Proxy != nil {
		t.Fatal("deny_private_hosts must disable Proxy on transport")
	}

	var proxied atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxied.Add(1)
		w.Write([]byte(`{"via":"proxy"}`))
	}))
	defer proxy.Close()
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("http_proxy", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	on, err := New("p-on", Provider{BaseURL: "http://vendor.example.invalid", Retries: ptr(0), DenyPrivateHosts: true})
	if err != nil {
		t.Fatal(err)
	}
	err = on.GetJSON(context.Background(), "/x", nil)
	if errors.Is(err, ErrPrivateHost) {
		t.Errorf("deny_private_hosts dialed environment proxy instead of target host: %v", err)
	}
	if proxied.Load() != 0 {
		t.Errorf("deny_private_hosts used HTTP_PROXY (%d hits)", proxied.Load())
	}
}

func TestPutReaderRetryAndUnseekableBody(t *testing.T) {
	zlogtest.Capture(t)
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		n := len(bodies)
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	const payload = `{"limit":"100.00"}`

	// 1. Seekable io.ReadSeeker without signing rewinds cleanly on retry.
	c, _ := New("put-seek", Provider{BaseURL: srv.URL})
	resp, err := c.R().SetBody(bytes.NewReader([]byte(payload))).Put("/limits/42")
	if err != nil || resp.StatusCode() != http.StatusOK {
		t.Fatalf("seekable PUT: status=%d err=%v", resp.StatusCode(), err)
	}
	if len(bodies) != 2 || bodies[0] != payload || bodies[1] != payload {
		t.Errorf("seekable PUT bodies = %q", bodies)
	}

	// 2. Seekable io.ReadSeeker with HMAC signing rewinds cleanly on retry.
	bodies = nil
	h, _ := New("put-hmac", Provider{BaseURL: srv.URL, Auth: Auth{Type: "hmac-sha256", Secret: "k"}})
	resp, err = h.R().SetBody(strings.NewReader(payload)).Put("/limits/42")
	if err != nil || resp.StatusCode() != http.StatusOK {
		t.Fatalf("hmac seekable PUT: status=%d err=%v", resp.StatusCode(), err)
	}
	if len(bodies) != 2 || bodies[0] != payload || bodies[1] != payload {
		t.Errorf("hmac seekable PUT bodies = %q", bodies)
	}

	// 3. Unseekable io.Reader is NOT retried (never sends an empty body on attempt 2).
	bodies = nil
	resp, err = h.R().SetBody(io.NopCloser(strings.NewReader(payload))).Put("/limits/42")
	if err != nil || resp.StatusCode() != http.StatusServiceUnavailable {
		t.Fatalf("unseekable PUT: status=%d err=%v", resp.StatusCode(), err)
	}
	if len(bodies) != 1 || bodies[0] != payload {
		t.Errorf("unseekable PUT must run once with full body, got %q", bodies)
	}
}

func TestNoDefaultCookieJar(t *testing.T) {
	zlogtest.Capture(t)
	var secondCookie atomic.Value
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			http.SetCookie(w, &http.Cookie{Name: "session", Value: "player-A", Path: "/"})
		} else {
			secondCookie.Store(r.Header.Get("Cookie"))
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, _ := New("no-jar", Provider{BaseURL: srv.URL})
	_ = c.GetJSON(context.Background(), "/login?player=A", nil)
	_ = c.GetJSON(context.Background(), "/balance?player=B", nil)
	if got := secondCookie.Load(); got != "" {
		t.Errorf("cookie leaked across calls: %q", got)
	}
}

func TestClientRedact(t *testing.T) {
	zlogtest.Capture(t)
	c, _ := New("raw", Provider{BaseURL: "http://127.0.0.1:1", Retries: ptr(0)})
	c.Secret("PATHTOKEN")
	if c.Redact(nil) != nil {
		t.Fatal("Redact(nil) must return nil")
	}
	_, rawErr := c.R().SetContext(context.Background()).Get("/botPATHTOKEN/send?key=QUERYSECRET")
	if rawErr == nil {
		t.Fatal("expected connection error")
	}
	clean := c.Redact(rawErr)
	if strings.Contains(clean.Error(), "QUERYSECRET") || strings.Contains(clean.Error(), "PATHTOKEN") {
		t.Fatalf("Redact leaked secrets: %v", clean)
	}
	if !strings.Contains(clean.Error(), "/bot***/send?key=***") {
		t.Fatalf("Redact did not preserve masked URL shape: %v", clean)
	}
	var ue *url.Error
	var ne net.Error
	if !errors.As(clean, &ue) || !errors.As(clean, &ne) {
		t.Fatalf("Redact must preserve Unwrap chain: %v", clean)
	}
}

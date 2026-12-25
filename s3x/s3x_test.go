package s3x

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func fake(t *testing.T) string {
	backend := s3mem.New()
	backend.CreateBucket("assets")
	srv := httptest.NewServer(gofakes3.New(backend).Server())
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestPutGetStatListDeleteUnderThePrefix(t *testing.T) {
	zlogtest.Capture(t)
	ctx := context.Background()
	c, err := Open(ctx, Target{Endpoint: fake(t), Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-user")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PutBytes(ctx, "avatars/42.png", []byte("png-bytes"), "image/png"); err != nil {
		t.Fatal(err)
	}
	b, err := c.GetBytes(ctx, "avatars/42.png")
	if err != nil || string(b) != "png-bytes" {
		t.Fatalf("get: %q %v", b, err)
	}
	o, err := c.Stat(ctx, "avatars/42.png")
	if err != nil || o.Size != 9 || o.ContentType != "image/png" {
		t.Fatalf("stat: %+v %v", o, err)
	}
	list, err := c.List(ctx, "avatars", 0)
	if err != nil || len(list) != 1 || list[0].Key != "avatars/42.png" {
		t.Fatalf("list: %+v %v", list, err)
	}
	if _, err := c.Stat(ctx, "avatars/none.png"); !errors.Is(err, ErrNotFound) {
		t.Errorf("stat missing: %v", err)
	}
	if _, err := c.GetBytes(ctx, "avatars/none.png"); !errors.Is(err, ErrNotFound) {
		t.Errorf("get missing: %v", err)
	}
	u, err := c.PresignGet(ctx, "avatars/42.png", 10*time.Minute)
	if err != nil || !strings.Contains(u, "/assets/ser-user/avatars/42.png") || !strings.Contains(u, "X-Amz-Signature") {
		t.Fatalf("presign: %q %v", u, err)
	}
	resp, err := http.Get(u)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("download through the presigned url: %v %v", err, resp)
	}
	if err := c.Delete(ctx, "avatars/42.png"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Stat(ctx, "avatars/42.png"); !errors.Is(err, ErrNotFound) {
		t.Errorf("after delete: %v", err)
	}
	if got := testutil.ToFloat64(metricsx.S3Requests.WithLabelValues("put", "ok")); got < 1 {
		t.Errorf("put counted %v", got)
	}
	if got := testutil.ToFloat64(metricsx.S3Requests.WithLabelValues("stat", "not_found")); got < 1 {
		t.Errorf("not_found counted %v", got)
	}
}

func TestOpenChecksTheBucket(t *testing.T) {
	zlogtest.Capture(t)
	if _, err := Open(context.Background(), Target{Endpoint: fake(t), Bucket: "nope", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "x"); err == nil || !strings.Contains(err.Error(), `bucket "nope"`) {
		t.Errorf("missing bucket: %v", err)
	}
}

func TestTargetFromRow(t *testing.T) {
	env := map[string]string{"S3_SECRET_ACCESS_KEY": "sek"}
	tg, err := TargetFromRow("seaweedfs:8333", "sportsbook-dev-assets", "ak", "path_style=true&insecure=true&secret_env=S3_SECRET_ACCESS_KEY", func(k string) string { return env[k] })
	if err != nil || tg.Endpoint != "http://seaweedfs:8333" || tg.Bucket != "sportsbook-dev-assets" || tg.AccessKey != "ak" || tg.SecretKey != "sek" || !tg.PathStyle {
		t.Fatalf("%+v %v", tg, err)
	}
	if _, err := TargetFromRow("h:1", "b", "ak", "secret_env=MISSING", func(string) string { return "" }); err == nil {
		t.Error("missing secret env accepted")
	}
	tg, _ = TargetFromRow("s3.amazonaws.com", "b", "ak", "path_style=false&region=ap-east-1", func(string) string { return "" })
	if tg.Endpoint != "https://s3.amazonaws.com" || tg.PathStyle || tg.Region != "ap-east-1" {
		t.Errorf("aws style: %+v", tg)
	}
}

func fakeTwo(t *testing.T) string {
	backend := s3mem.New()
	backend.CreateBucket("assets")
	backend.CreateBucket("public")
	srv := httptest.NewServer(gofakes3.New(backend).Server())
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestPublicBucketAndURLs(t *testing.T) {
	zlogtest.Capture(t)
	ctx := context.Background()
	ep := fakeTwo(t)
	c, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", PublicBucket: "public", PublicEndpoint: "http://s3.example.com", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-member")
	if err != nil {
		t.Fatal(err)
	}
	pub := c.Public()
	if pub == nil || !pub.IsPublic() || c.IsPublic() {
		t.Fatalf("public client: %v", pub)
	}
	if err := pub.PutBytes(ctx, "avatars/42.png", []byte("png"), "image/png"); err != nil {
		t.Fatal(err)
	}
	// The object went to the public bucket, under the same prefix; the private bucket does not have it.
	if b, err := pub.GetBytes(ctx, "avatars/42.png"); err != nil || string(b) != "png" {
		t.Fatalf("public get: %q %v", b, err)
	}
	if _, err := c.Stat(ctx, "avatars/42.png"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("private bucket should not have it: %v", err)
	}
	// URL is built on the public endpoint, bucket and prefix; the private bucket has no URL.
	if got := pub.URL("avatars/42 b.png"); got != "http://s3.example.com/public/ser-member/avatars/42%20b.png" {
		t.Fatalf("url: %s", got)
	}
	if c.URL("x") != "" {
		t.Fatal("private bucket must not give a plain URL")
	}
	// Presigned URLs are signed for the public endpoint, on both buckets.
	for _, cl := range []*Client{c, pub} {
		u, err := cl.PresignGet(ctx, "avatars/42.png", time.Minute)
		if err != nil || !strings.HasPrefix(u, "http://s3.example.com/"+cl.Bucket()+"/ser-member/avatars/42.png?") {
			t.Fatalf("presign: %s %v", u, err)
		}
	}
}

func TestPublicURLOverridesAndVirtualHost(t *testing.T) {
	zlogtest.Capture(t)
	ctx := context.Background()
	ep := fakeTwo(t)
	c, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", PublicBucket: "public", PublicURL: "https://cdn.example.com/", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-member")
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Public().URL("/banners/1.png"); got != "https://cdn.example.com/ser-member/banners/1.png" {
		t.Fatalf("cdn url: %s", got)
	}
	if got := publicBase("https://s3.ap-east-1.amazonaws.com", "assets", false); got != "https://assets.s3.ap-east-1.amazonaws.com" {
		t.Fatalf("virtual host: %s", got)
	}
}

func TestOpenWithoutPublicBucketAndWithTheSameBucket(t *testing.T) {
	zlogtest.Capture(t)
	ctx := context.Background()
	ep := fakeTwo(t)
	c, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-member")
	if err != nil || c.Public() != nil {
		t.Fatalf("no public bucket: %v %v", c.Public(), err)
	}
	if _, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", PublicBucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-member"); err == nil || !strings.Contains(err.Error(), "must not be the private one") {
		t.Fatalf("same bucket must be refused: %v", err)
	}
	if _, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", PublicBucket: "missing", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-member"); err == nil || !strings.Contains(err.Error(), "public bucket") {
		t.Fatalf("missing public bucket must fail at start: %v", err)
	}
}

func TestTargetFromRowPublicParams(t *testing.T) {
	tg, err := TargetFromRow("s3.internal:8333", "assets", "ak", "path_style=true&insecure=true&secret_env=SK&public_bucket=public&public_endpoint=http://s3.example.com&public_url=https://cdn.example.com", func(string) string { return "sk" })
	if err != nil {
		t.Fatal(err)
	}
	if tg.Endpoint != "http://s3.internal:8333" || tg.PublicBucket != "public" || tg.PublicEndpoint != "http://s3.example.com" || tg.PublicURL != "https://cdn.example.com" {
		t.Fatalf("%+v", tg)
	}
	if st := (Config{Endpoint: "e", Bucket: "b", PublicBucket: "p", PublicEndpoint: "pe", PublicURL: "pu"}).Static(); st.PublicBucket != "p" || st.PublicEndpoint != "pe" || st.PublicURL != "pu" {
		t.Fatalf("%+v", st)
	}
}

func TestGetAndGetBytesTimeouts(t *testing.T) {
	logs := zlogtest.Capture(t)
	backend := s3mem.New()
	backend.CreateBucket("assets")
	real := gofakes3.New(backend).Server()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			switch {
			case strings.Contains(r.URL.Path, "/stuck-headers/"):
				select {
				case <-release:
				case <-r.Context().Done():
				}
				return
			case strings.Contains(r.URL.Path, "/stuck-body/"):
				w.Header().Set("Content-Length", "1000")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(make([]byte, 10))
				w.(http.Flusher).Flush()
				select {
				case <-release:
				case <-r.Context().Done():
				}
				return
			case strings.Contains(r.URL.Path, "/trickle-body/"):
				w.Header().Set("Content-Length", "1000")
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				for i := 0; i < 20; i++ {
					select {
					case <-time.After(60 * time.Millisecond):
						if _, err := w.Write([]byte("a")); err != nil {
							return
						}
						w.(http.Flusher).Flush()
					case <-release:
						return
					case <-r.Context().Done():
						return
					}
				}
				return
			}
		}
		real.ServeHTTP(w, r)
	}))
	defer srv.Close()
	defer close(release)

	c, err := Open(context.Background(),
		Target{Endpoint: srv.URL, Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true},
		Config{Timeout: config.Duration(180 * time.Millisecond)},
		"svc-timeout",
	)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Caller deadline shorter than s3.timeout bounds waiting for headers.
	beforeErrMetric := testutil.ToFloat64(metricsx.S3Requests.WithLabelValues("get", "error"))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, _, err := c.Get(ctx, "stuck-headers/a.csv"); err == nil {
		t.Fatal("expected header timeout error")
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Errorf("Get header caller deadline took %v", took)
	}
	if testutil.ToFloat64(metricsx.S3Requests.WithLabelValues("get", "error")) <= beforeErrMetric {
		t.Error("failed Get must increment s3_requests_total{op=\"get\",status=\"error\"}")
	}
	if !logs.Has("ERROR", "s3 get failed") {
		t.Error("failed Get must log error record")
	}

	// 2. s3.timeout bounds waiting for headers even when caller ctx has no deadline.
	start = time.Now()
	if _, _, err := c.Get(context.Background(), "stuck-headers/b.csv"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Get s3.timeout: err = %v, want DeadlineExceeded", err)
	}
	if took := time.Since(start); took > 600*time.Millisecond {
		t.Errorf("Get s3.timeout took %v", took)
	}

	// 3. Stalled mid-body read on Get triggers idle timeout (s3.timeout).
	body, _, err := c.Get(context.Background(), "stuck-body/c.csv")
	if err != nil {
		t.Fatalf("Get headers should succeed: %v", err)
	}
	start = time.Now()
	_, readErr := io.ReadAll(body)
	_ = body.Close()
	if !errors.Is(readErr, context.DeadlineExceeded) {
		t.Errorf("stalled body Read: err = %v, want DeadlineExceeded", readErr)
	}
	if took := time.Since(start); took > 600*time.Millisecond {
		t.Errorf("stalled body Read took %v", took)
	}

	// 4. GetBytes bounds the entire download (even slow-trickle bytes) within s3.timeout and caller ctx.
	start = time.Now()
	if _, err := c.GetBytes(context.Background(), "trickle-body/d.csv"); err == nil {
		t.Fatal("expected GetBytes total timeout on slow trickle")
	}
	if took := time.Since(start); took > 600*time.Millisecond {
		t.Errorf("GetBytes slow trickle took %v", took)
	}
}

func TestListRootAndPagination(t *testing.T) {
	zlogtest.Capture(t)
	ctx := context.Background()
	c, err := Open(ctx, Target{Endpoint: fake(t), Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PutBytes(ctx, "a.txt", []byte("x"), "text/plain"); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBytes(ctx, "docs/b.txt", []byte("x"), "text/plain"); err != nil {
		t.Fatal(err)
	}

	// Both "" and "/" list the service's root (<service>/, never <service>//).
	for _, root := range []string{"", "/"} {
		list, err := c.List(ctx, root, 0)
		if err != nil || len(list) != 2 {
			t.Fatalf("List(%q) = %+v, err=%v (want 2 objects)", root, list, err)
		}
	}
	for _, sub := range []string{"docs", "docs/", "/docs/"} {
		list, err := c.List(ctx, sub, 0)
		if err != nil || len(list) != 1 || list[0].Key != "docs/b.txt" {
			t.Fatalf("List(%q) = %+v, err=%v", sub, list, err)
		}
	}

	// Pagination across >1000 objects with ContinuationToken.
	for i := 0; i < 1005; i++ {
		if err := c.PutBytes(ctx, fmt.Sprintf("many/%04d", i), []byte("x"), ""); err != nil {
			t.Fatal(err)
		}
	}
	// limit <= 0 defaults to 1000.
	defaultPage, err := c.List(ctx, "many", 0)
	if err != nil || len(defaultPage) != 1000 {
		t.Fatalf("List(many, 0): len=%d err=%v, want 1000", len(defaultPage), err)
	}
	// limit > 1000 paginates through all 1005 keys.
	all, err := c.List(ctx, "many", 5000)
	if err != nil || len(all) != 1005 {
		t.Fatalf("List(many, 5000): len=%d err=%v, want 1005", len(all), err)
	}
	if all[0].Key != "many/0000" || all[1004].Key != "many/1004" {
		t.Errorf("first=%q last=%q", all[0].Key, all[1004].Key)
	}
}

func TestClientSpans(t *testing.T) {
	zlogtest.Capture(t)
	was := otel.GetTracerProvider()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	defer otel.SetTracerProvider(was)

	ctx := context.Background()
	c, err := Open(ctx, Target{Endpoint: fake(t), Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-files")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PutBytes(ctx, "doc.txt", []byte("hi"), "text/plain"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Stat(ctx, "missing.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat missing: %v", err)
	}

	// Trigger a real transport failure to verify error span status.
	dead, err := Open(ctx, Target{Endpoint: fake(t), Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "ser-files")
	if err != nil {
		t.Fatal(err)
	}
	dead.bucket = "nonexistent-bucket"
	_ = dead.PutBytes(ctx, "fail.txt", []byte("x"), "text/plain")

	ended := rec.Ended()
	if len(ended) < 3 {
		t.Fatalf("expected >= 3 spans, got %d", len(ended))
	}

	checkSpan := func(sp sdktrace.ReadOnlySpan, wantName, wantMethod, wantBucket string, wantErr bool) {
		t.Helper()
		if sp.Name() != wantName || sp.SpanKind() != trace.SpanKindClient {
			t.Errorf("span name=%q kind=%v, want %q client", sp.Name(), sp.SpanKind(), wantName)
		}
		attrs := map[string]string{}
		for _, a := range sp.Attributes() {
			attrs[string(a.Key)] = a.Value.Emit()
		}
		if attrs["rpc.system"] != "aws-api" || attrs["rpc.service"] != "S3" || attrs["rpc.method"] != wantMethod || attrs["aws.s3.bucket"] != wantBucket {
			t.Errorf("span %s attrs = %v", sp.Name(), attrs)
		}
		if wantErr && sp.Status().Code != codes.Error {
			t.Errorf("span %s status = %v, want Error", sp.Name(), sp.Status())
		}
		if !wantErr && sp.Status().Code == codes.Error {
			t.Errorf("span %s unexpected Error status: %v", sp.Name(), sp.Status())
		}
	}
	checkSpan(ended[0], "s3.put", "PutObject", "assets", false)
	checkSpan(ended[1], "s3.stat", "HeadObject", "assets", false)
	checkSpan(ended[2], "s3.put", "PutObject", "nonexistent-bucket", true)
}

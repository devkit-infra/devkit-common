package s3x

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type recordedRequest struct {
	method string
	path   string
	query  url.Values
	header http.Header
}

type recorder struct {
	mu   sync.Mutex
	reqs []recordedRequest
}

func (r *recorder) take() []recordedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.reqs
	r.reqs = nil
	return out
}

func recordedFake(t *testing.T) (*Client, *recorder) {
	t.Helper()
	zlogtest.Capture(t)
	backend := s3mem.New()
	backend.CreateBucket("assets")
	backend.CreateBucket("public")
	real := gofakes3.New(backend).Server()
	rec := &recorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		rec.reqs = append(rec.reqs, recordedRequest{r.Method, r.URL.Path, r.URL.Query(), r.Header.Clone()})
		rec.mu.Unlock()
		real.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	c, err := Open(context.Background(), Target{Endpoint: srv.URL, Bucket: "assets", PublicBucket: "public", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{Prefix: "media"}, "svc")
	if err != nil {
		t.Fatal(err)
	}
	rec.take()
	return c, rec
}

func putPresigned(t *testing.T, u string, data []byte, headers http.Header) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, u, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	for k, vs := range headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		t.Fatalf("PUT presigned: %d %s", resp.StatusCode, body)
	}
	return resp.Header.Get("ETag")
}

func exerciseStorage(t *testing.T, c *Client, backend string) {
	t.Helper()
	ctx := context.Background()
	opts := []PutOption{
		WithCacheControl("public, max-age=31536000, immutable"),
		WithContentDisposition(`attachment; filename="a.bin"`),
		WithMetadata(map[string]string{"Owner": "42"}),
	}
	checkMeta := func(t *testing.T, key string) {
		t.Helper()
		o, err := c.Stat(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		wantCache := "public, max-age=31536000, immutable"
		wantDisposition := `attachment; filename="a.bin"`
		// gofakes3 does not store Cache-Control; the recorded request is
		// checked separately.
		if backend == "fake" {
			wantCache = ""
		}
		// SeaweedFS 3.80 does not retain these two headers for multipart uploads.
		if backend == "seaweedfs" && strings.HasPrefix(key, "video/") {
			wantCache = ""
			wantDisposition = `inline; filename="file.bin"`
		}
		if o.CacheControl != wantCache || o.ContentDisposition != wantDisposition || o.Metadata["owner"] != "42" {
			t.Fatalf("%s metadata: %+v", key, o)
		}
	}

	t.Run("options", func(t *testing.T) {
		// Compile-time check that *Client keeps its legacy Put/PutBytes/PresignPut signatures.
		var _ interface {
			Put(context.Context, string, io.Reader, string) error
			PutBytes(context.Context, string, []byte, string) error
			PresignPut(context.Context, string, string, time.Duration) (string, error)
		} = c

		if err := c.PutWithOptions(ctx, "opts/a", strings.NewReader("0123456789"), "application/octet-stream", opts...); err != nil {
			t.Fatal(err)
		}
		checkMeta(t, "opts/a")
		if err := c.PutBytesWithOptions(ctx, "opts/b", []byte("b"), "", opts...); err != nil {
			t.Fatal(err)
		}
		checkMeta(t, "opts/b")

		p, err := c.PresignPutRequest(ctx, "opts/c", "text/plain", time.Minute, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if p.Headers.Get("Cache-Control") == "" || p.Headers.Get("X-Amz-Meta-Owner") != "42" {
			t.Fatalf("presigned headers: %v", p.Headers)
		}
		putPresigned(t, p.URL, []byte("c"), p.Headers)
		checkMeta(t, "opts/c")

		parsed, _ := url.Parse(p.URL)
		signed := parsed.Query().Get("X-Amz-SignedHeaders")
		for _, h := range []string{"cache-control", "content-disposition", "x-amz-meta-owner"} {
			if !strings.Contains(signed, h) {
				t.Errorf("signed headers %q lack %s", signed, h)
			}
		}

		if u, err := c.PresignPut(ctx, "opts/d", "text/plain", time.Minute); err != nil || u == "" {
			t.Fatalf("PresignPut: u=%q err=%v", u, err)
		}
	})

	t.Run("range", func(t *testing.T) {
		if err := c.PutBytes(ctx, "range/a", []byte("0123456789"), "text/plain"); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			start, end int64
			want       string
		}{
			{0, 0, "0"},
			{2, 5, "2345"},
			{7, -1, "789"},
			{8, 100, "89"},
		} {
			body, obj, err := c.RangeGet(ctx, "range/a", tc.start, tc.end)
			if err != nil {
				t.Fatalf("range %d-%d: %v", tc.start, tc.end, err)
			}
			data, err := io.ReadAll(body)
			body.Close()
			// gofakes3 sends the checksum of the whole object with a range.
			if backend == "fake" && err != nil && strings.Contains(err.Error(), "checksum did not match") {
				err = nil
			}
			if err != nil || string(data) != tc.want || obj.Size != int64(len(tc.want)) || obj.ContentRange == "" {
				t.Errorf("range %d-%d: %q %+v %v", tc.start, tc.end, data, obj, err)
			}
		}
		if body, _, err := c.RangeGet(ctx, "range/a", 20, 30); err == nil {
			body.Close()
			t.Error("unsatisfiable range succeeded")
		}
		if _, _, err := c.RangeGet(ctx, "range/missing", 0, 1); !errors.Is(err, ErrNotFound) {
			t.Errorf("missing range object: %v", err)
		}
		for _, r := range [][2]int64{{-1, 2}, {3, 2}, {0, -2}} {
			if _, _, err := c.RangeGet(ctx, "range/a", r[0], r[1]); err == nil {
				t.Errorf("invalid range %v accepted", r)
			}
		}
	})

	t.Run("multipart", func(t *testing.T) {
		key := "video/42/file.bin"
		id, err := c.InitMultipart(ctx, key, "video/mp4", opts...)
		if err != nil {
			t.Fatal(err)
		}
		first := bytes.Repeat([]byte("a"), 5*1024*1024)
		last := []byte("last part")
		u1, err := c.PresignUploadPart(ctx, key, id, 1, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		etag1 := putPresigned(t, u1, first, nil)

		// Resume: the service lists what already arrived.
		listed, err := c.ListParts(ctx, key, id)
		if err != nil {
			t.Fatal(err)
		}
		if len(listed) != 1 || listed[0].PartNumber != 1 || listed[0].Size != int64(len(first)) || listed[0].ETag != etag1 {
			t.Fatalf("listed parts: %+v, etag %s", listed, etag1)
		}
		u2, err := c.PresignUploadPart(ctx, key, id, 2, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		etag2 := putPresigned(t, u2, last, nil)
		parts := []Part{{PartNumber: 2, ETag: etag2}, listed[0]}
		obj, err := c.CompleteMultipart(ctx, key, id, parts)
		if err != nil {
			t.Fatal(err)
		}
		if obj.Key != key || obj.ETag == "" {
			t.Fatalf("completed: %+v", obj)
		}
		if parts[0].PartNumber != 2 {
			t.Error("completion reordered the caller's slice")
		}
		body, _, err := c.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(body)
		body.Close()
		if err != nil || !bytes.Equal(data, append(first, last...)) {
			t.Fatalf("completed content differs: len=%d err=%v", len(data), err)
		}
		checkMeta(t, key)

		aborted, err := c.InitMultipart(ctx, "video/42/abort.bin", "")
		if err != nil {
			t.Fatal(err)
		}
		ua, err := c.PresignUploadPart(ctx, "video/42/abort.bin", aborted, 1, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		ea := putPresigned(t, ua, []byte("discard"), nil)
		if err := c.AbortMultipart(ctx, "video/42/abort.bin", aborted); err != nil {
			t.Fatal(err)
		}
		remaining, err := c.ListParts(ctx, "video/42/abort.bin", aborted)
		if backend == "seaweedfs" && err == nil {
			// SeaweedFS 3.80 lists an aborted upload as empty.
			if len(remaining) != 0 {
				t.Errorf("aborted upload retains parts: %+v", remaining)
			}
		} else if !errors.Is(err, ErrNotFound) {
			t.Errorf("list aborted upload: %v", err)
		}
		if _, err := c.CompleteMultipart(ctx, "video/42/abort.bin", aborted, []Part{{PartNumber: 1, ETag: ea}}); err == nil {
			t.Error("completed an aborted upload")
		}
		if err := c.AbortMultipart(ctx, "video/42/abort.bin", aborted); err != nil {
			t.Errorf("abort again: %v", err)
		}
	})
}

func TestOptionsRangeAndMultipart(t *testing.T) {
	c, rec := recordedFake(t)
	for _, cl := range []*Client{c, c.Public()} {
		name := cl.Bucket()
		t.Run(name, func(t *testing.T) {
			rec.take()
			exerciseStorage(t, cl, "fake")
			for _, r := range rec.take() {
				if !strings.HasPrefix(r.path, "/"+cl.Bucket()+"/media/") {
					t.Errorf("request outside prefix: %s %s", r.method, r.path)
				}
				initial := r.method == http.MethodPost && r.query.Has("uploads") && strings.HasSuffix(r.path, "/file.bin")
				single := r.method == http.MethodPut && strings.Contains(r.path, "/opts/")
				if initial || single {
					if r.header.Get("Cache-Control") != "public, max-age=31536000, immutable" ||
						r.header.Get("Content-Disposition") != `attachment; filename="a.bin"` ||
						r.header.Get("X-Amz-Meta-Owner") != "42" {
						t.Errorf("upload headers: %s %s %v", r.method, r.path, r.header)
					}
				}
			}
		})
	}
}

// TestSeaweedFS runs against a throwaway SeaweedFS:
// S3X_TEST_ENDPOINT=http://127.0.0.1:8333 go test ./s3x -run TestSeaweedFS
func TestSeaweedFS(t *testing.T) {
	ep := os.Getenv("S3X_TEST_ENDPOINT")
	if ep == "" {
		t.Skip("S3X_TEST_ENDPOINT is not set")
	}
	zlogtest.Capture(t)
	ctx := context.Background()
	c, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", PublicBucket: "public", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{Prefix: "media"}, "svc")
	if err != nil {
		t.Fatal(err)
	}
	for _, cl := range []*Client{c, c.Public()} {
		t.Run(cl.Bucket(), func(t *testing.T) { exerciseStorage(t, cl, "seaweedfs") })
	}

	t.Run("other service cannot use upload", func(t *testing.T) {
		other, err := Open(ctx, Target{Endpoint: ep, Bucket: "assets", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{Prefix: "other"}, "svc")
		if err != nil {
			t.Fatal(err)
		}
		id, err := c.InitMultipart(ctx, "shared.bin", "")
		if err != nil {
			t.Fatal(err)
		}
		defer c.AbortMultipart(ctx, "shared.bin", id)
		if parts, err := other.ListParts(ctx, "shared.bin", id); err == nil {
			t.Errorf("other service listed upload: %+v", parts)
		}
		if _, err := other.CompleteMultipart(ctx, "shared.bin", id, []Part{{PartNumber: 1, ETag: "x"}}); err == nil {
			t.Error("other service completed upload")
		}
		_ = other.AbortMultipart(ctx, "shared.bin", id)
		if _, err := c.ListParts(ctx, "shared.bin", id); err != nil {
			t.Errorf("other service affected the upload: %v", err)
		}
	})
}

func TestPrefixIsolationRejectsTraversal(t *testing.T) {
	c, rec := recordedFake(t)
	ctx := context.Background()
	signer, err := NewPathSigner(HMACConfig{BaseURL: "https://cdn.example.com", Secret: strings.Repeat("s", 16), Prefix: "media"})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"../other/a", "a/../../other/a", "./a", "/../other/a"} {
		calls := map[string]func() error{
			"put":      func() error { return c.Put(ctx, key, strings.NewReader("x"), "") },
			"putbytes": func() error { return c.PutBytes(ctx, key, nil, "") },
			"get":      func() error { _, _, err := c.Get(ctx, key); return err },
			"range":    func() error { _, _, err := c.RangeGet(ctx, key, 0, 1); return err },
			"stat":     func() error { _, err := c.Stat(ctx, key); return err },
			"delete":   func() error { return c.Delete(ctx, key) },
			"list":     func() error { _, err := c.List(ctx, key, 1); return err },
			"presignget": func() error {
				_, err := c.PresignGet(ctx, key, time.Minute)
				return err
			},
			"presignput": func() error { _, err := c.PresignPut(ctx, key, "", time.Minute); return err },
			"presignrequest": func() error {
				_, err := c.PresignPutRequest(ctx, key, "", time.Minute)
				return err
			},
			"init": func() error { _, err := c.InitMultipart(ctx, key, ""); return err },
			"part": func() error { _, err := c.PresignUploadPart(ctx, key, "id", 1, time.Minute); return err },
			"parts": func() error {
				_, err := c.ListParts(ctx, key, "id")
				return err
			},
			"complete": func() error {
				_, err := c.CompleteMultipart(ctx, key, "id", []Part{{PartNumber: 1, ETag: "x"}})
				return err
			},
			"abort": func() error { return c.AbortMultipart(ctx, key, "id") },
			"sign":  func() error { _, err := c.SignWith(signer, key, time.Minute); return err },
		}
		for name, call := range calls {
			if err := call(); err == nil {
				t.Errorf("%s(%q) succeeded", name, key)
			}
		}
		if u := c.Public().URL(key); u != "" {
			t.Errorf("public URL(%q) = %q", key, u)
		}
	}
	if reqs := rec.take(); len(reqs) != 0 {
		t.Errorf("invalid keys sent requests: %+v", reqs)
	}
}

func TestMultipartValidationAndPagination(t *testing.T) {
	zlogtest.Capture(t)
	ctx := context.Background()
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path == "/assets" || r.URL.Path == "/assets/" {
			w.Header().Set("Content-Type", "application/xml")
			io.WriteString(w, `<ListBucketResult><Name>assets</Name><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		switch {
		case r.Method == http.MethodGet && q.Has("uploadId"):
			if q.Get("part-number-marker") == "" {
				io.WriteString(w, `<ListPartsResult><Key>svc/a</Key><IsTruncated>true</IsTruncated><NextPartNumberMarker>1</NextPartNumberMarker><Part><PartNumber>1</PartNumber><ETag>"one"</ETag><Size>5</Size></Part></ListPartsResult>`)
			} else {
				io.WriteString(w, `<ListPartsResult><Key>svc/a</Key><IsTruncated>false</IsTruncated><Part><PartNumber>2</PartNumber><ETag>"two"</ETag><Size>3</Size></Part></ListPartsResult>`)
			}
		case r.Method == http.MethodPost && q.Has("uploadId"):
			io.WriteString(w, `<Error><Code>InternalError</Code><Message>failed</Message></Error>`)
		case r.Method == http.MethodGet:
			io.WriteString(w, "whole object")
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	c, err := Open(ctx, Target{Endpoint: srv.URL, Bucket: "assets", PublicEndpoint: "https://public.example.com", AccessKey: "k", SecretKey: "s", PathStyle: true}, Config{}, "svc")
	if err != nil {
		t.Fatal(err)
	}
	parts, err := c.ListParts(ctx, "a", "id")
	if err != nil || len(parts) != 2 || parts[1].PartNumber != 2 {
		t.Fatalf("paginated parts: %+v %v", parts, err)
	}
	if _, err := c.CompleteMultipart(ctx, "a", "id", parts); err == nil {
		t.Error("embedded completion error ignored")
	}
	if body, _, err := c.RangeGet(ctx, "a", 0, 2); err == nil {
		body.Close()
		t.Error("ignored range accepted")
	}
	u, err := c.PresignUploadPart(ctx, "/a", "id", 3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parsed, _ := url.Parse(u)
	if parsed.Host != "public.example.com" || parsed.Path != "/assets/svc/a" || parsed.Query().Get("partNumber") != "3" || parsed.Query().Get("uploadId") != "id" {
		t.Errorf("part URL: %s", u)
	}

	mu.Lock()
	before := len(calls)
	mu.Unlock()
	for _, n := range []int32{0, -1, 10001} {
		if _, err := c.PresignUploadPart(ctx, "a", "id", n, time.Minute); err == nil {
			t.Errorf("part %d accepted", n)
		}
	}
	if _, err := c.PresignUploadPart(ctx, "a", "id", 1, 0); err == nil {
		t.Error("zero ttl accepted")
	}
	if _, err := c.ListParts(ctx, "a", ""); err == nil {
		t.Error("empty upload id accepted")
	}
	if _, err := c.InitMultipart(ctx, "", ""); err == nil {
		t.Error("empty key accepted")
	}
	for _, p := range [][]Part{nil, {{PartNumber: 1}}, {{PartNumber: 1, ETag: "a"}, {PartNumber: 1, ETag: "b"}}} {
		if _, err := c.CompleteMultipart(ctx, "a", "id", p); err == nil {
			t.Errorf("invalid completion %v accepted", p)
		}
	}
	for i, opt := range []PutOption{
		WithCacheControl("x\r\nInjected: y"),
		WithContentDisposition("x\ny"),
		WithMetadata(map[string]string{"bad name": "v"}),
		WithMetadata(map[string]string{"A": "1", "a": "2"}),
	} {
		if err := c.PutBytesWithOptions(ctx, "a", []byte("x"), "", opt); err == nil {
			t.Errorf("invalid option %d accepted", i)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != before {
		t.Errorf("invalid calls sent requests: %v", calls[before:])
	}
}

func TestDefaultPutSendsNoOptionalHeaders(t *testing.T) {
	c, rec := recordedFake(t)
	ctx := context.Background()
	if err := c.PutBytes(ctx, "plain", []byte("x"), "text/plain"); err != nil {
		t.Fatal(err)
	}
	reqs := rec.take()
	if len(reqs) != 1 {
		t.Fatal(fmt.Sprint(reqs))
	}
	for _, h := range []string{"Cache-Control", "Content-Disposition"} {
		if v := reqs[0].header.Get(h); v != "" {
			t.Errorf("%s = %q", h, v)
		}
	}
	out, err := c.Raw().HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("assets"), Key: aws.String("media/plain")})
	if err != nil || aws.ToString(out.ContentType) != "text/plain" {
		t.Fatalf("head: %+v %v", out, err)
	}
}

// Package s3x is object storage for a service (SeaweedFS on dev, any S3 in
// production): files a service keeps (avatars, documents, exports) go into
// one bucket under a prefix of the service's own. The configuration decides
// whether a service has it (`s3.enabled`) and where (static, or the
// deployment's datasource table); the Runtime opens it; `rt.S3` is the
// client. Every call is a span, a log record at debug and a metric.
//
// Two buckets, one rule for the files of a product: the private bucket
// (rt.S3) holds what only the service and the owner may see (documents,
// exports) and hands it out as presigned URLs with a lifetime; the public
// bucket (rt.S3.Public()) holds what any browser may show (avatars, banners,
// logos) and has a plain URL per object (URL). The database stores the key
// in both cases, never a URL: the URL is built when a response is written,
// so a change of domain, bucket or CDN is a change of configuration.
package s3x

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

const tracerName = "github.com/devkit-infra/devkit-common/s3x"

// Config is the `s3:` section of a service configuration.
type Config struct {
	// Enabled opens the client at start; rt.S3 is nil otherwise.
	Enabled bool `yaml:"enabled"`
	// Source: "static" (the fields below) or "platform" (the datasource
	// row of kind s3 for this deployment: endpoint, bucket, and the names
	// of the environment variables that hold the keys).
	Source string `yaml:"source"`
	// Endpoint, Bucket, AccessKey, SecretKey, Region: with source static.
	// Endpoint "http://127.0.0.1:8333" for a local SeaweedFS
	// (docker run -d -p 8333:8333 chrislusf/seaweedfs server -s3).
	Endpoint  string `yaml:"endpoint"`
	Bucket    string `yaml:"bucket"`
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
	Region    string `yaml:"region"`
	// PathStyle addresses the bucket in the path (SeaweedFS, MinIO: true,
	// the default) instead of as a subdomain (AWS: false).
	PathStyle *bool `yaml:"path_style"`
	// Prefix is the folder of this service inside the bucket. Default: the
	// service name. Every key a service uses is under it, so services do
	// not step on each other's files.
	Prefix string `yaml:"prefix"`
	// PublicBucket is the bucket anyone may read (the deployment makes it
	// anonymous-read): files a browser shows. Same prefix rule. Empty: no
	// public bucket, Public() is nil. With source platform it comes from
	// the datasource row (params public_bucket).
	PublicBucket string `yaml:"public_bucket"`
	// PublicEndpoint is the S3 address browsers reach, when Endpoint is an
	// address inside the cluster: presigned URLs are signed for it and the
	// public bucket's URLs are built on it. Default: Endpoint. With source
	// platform: params public_endpoint.
	PublicEndpoint string `yaml:"public_endpoint"`
	// PublicURL replaces "<PublicEndpoint>/<PublicBucket>" as the base of
	// the public bucket's URLs: a CDN in front of the bucket. With source
	// platform: params public_url.
	PublicURL string `yaml:"public_url"`
	// Timeout of one request. Default 30s (uploads can be large).
	Timeout config.Duration `yaml:"timeout"`
	// CDN configures signed delivery lines. Applies to both sources.
	CDN *CDNConfig `yaml:"cdn"`
}

const (
	SourceStatic   = "static"
	SourcePlatform = "platform"
	defaultTimeout = 30 * time.Second
	defaultRegion  = "us-east-1"
)

func (c Config) SourceName() string {
	if c.Source == "" {
		return SourceStatic
	}
	return c.Source
}

// Validate checks the section.
func (c Config) Validate() error {
	if c.Timeout < 0 {
		return fmt.Errorf("s3x: s3.timeout %s: must not be negative", time.Duration(c.Timeout))
	}
	if c.CDN != nil {
		if err := c.CDN.validate(); err != nil {
			return err
		}
	}
	switch c.SourceName() {
	case SourceStatic:
		if c.Endpoint == "" || c.Bucket == "" {
			return fmt.Errorf("s3x: s3.source static needs s3.endpoint and s3.bucket")
		}
	case SourcePlatform:
	default:
		return fmt.Errorf("s3x: s3.source %q: static or platform", c.Source)
	}
	return nil
}

// Target is where the client connects, however the configuration said it.
type Target struct {
	Endpoint  string // scheme://host:port
	Bucket    string
	AccessKey string
	SecretKey string
	Region    string
	PathStyle bool
	// PublicBucket, PublicEndpoint, PublicURL: see Config.
	PublicBucket   string
	PublicEndpoint string
	PublicURL      string
}

// Static is the Target of a static configuration.
func (c Config) Static() Target {
	return Target{Endpoint: c.Endpoint, Bucket: c.Bucket, AccessKey: c.AccessKey, SecretKey: c.SecretKey, Region: c.Region, PathStyle: c.PathStyle == nil || *c.PathStyle,
		PublicBucket: c.PublicBucket, PublicEndpoint: c.PublicEndpoint, PublicURL: c.PublicURL}
}

// TargetFromRow builds the Target from a datasource row of kind s3: host and
// port, db_name as the bucket, the access key from the variable named by
// password_env (already read: accessKey), and params
// "path_style=true&insecure=true&secret_env=S3_SECRET_ACCESS_KEY
// &public_bucket=<bucket>&public_endpoint=http://s3.example.com&public_url=https://cdn.example.com".
func TargetFromRow(addr, bucket, accessKey, params string, getenv func(string) string) (Target, error) {
	q, err := url.ParseQuery(params)
	if err != nil {
		return Target{}, fmt.Errorf("s3x: datasource params %q: %w", params, err)
	}
	t := Target{Bucket: bucket, AccessKey: accessKey, PathStyle: q.Get("path_style") != "false", Region: q.Get("region"),
		PublicBucket: q.Get("public_bucket"), PublicEndpoint: q.Get("public_endpoint"), PublicURL: q.Get("public_url")}
	scheme := "https"
	if q.Get("insecure") == "true" {
		scheme = "http"
	}
	t.Endpoint = scheme + "://" + addr
	if env := q.Get("secret_env"); env != "" {
		if t.SecretKey = getenv(env); t.SecretKey == "" {
			return Target{}, fmt.Errorf("s3x: the S3 secret key is to come from the environment variable %q, which is not set", env)
		}
	}
	if t.Bucket == "" {
		return Target{}, fmt.Errorf("s3x: the datasource row of kind s3 has no db_name (the bucket)")
	}
	return t, nil
}

// Client is one bucket seen through one prefix.
type Client struct {
	api     *s3.Client
	presign *s3.PresignClient
	bucket  string
	prefix  string
	timeout time.Duration
	public  *Client // the public bucket, nil without one
	baseURL string  // the public bucket's URL base ("" on the private bucket)
	cdn     *CDN
}

// Object is what Stat and Get say about an object.
type Object struct {
	Key          string
	Size         int64
	ContentType  string
	LastModified time.Time
	ETag         string
	// CacheControl, ContentDisposition and Metadata are filled by Get,
	// RangeGet and Stat.
	CacheControl       string
	ContentDisposition string
	Metadata           map[string]string
	// ContentRange is set by RangeGet: "bytes <start>-<end>/<total>".
	ContentRange string
}

// ErrNotFound: no object under that key.
var ErrNotFound = errors.New("s3x: object not found")

// Open connects, checks the bucket exists and the keys may list this
// service's prefix in it (checkBucket), and returns the client.
func Open(ctx context.Context, t Target, cfg Config, service string) (*Client, error) {
	if t.Endpoint == "" || t.Bucket == "" {
		return nil, fmt.Errorf("s3x: target is incomplete: endpoint=%q bucket=%q", t.Endpoint, t.Bucket)
	}
	region := t.Region
	if region == "" {
		region = defaultRegion
	}
	opts := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(region)}
	if t.AccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(t.AccessKey, t.SecretKey, "")))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("s3x: aws config: %w", err)
	}
	api := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(t.Endpoint)
		o.UsePathStyle = t.PathStyle
	})
	// Presigned URLs are for browsers: signed for the public endpoint when
	// the service reaches S3 by an address browsers cannot.
	publicEndpoint := strings.TrimRight(t.PublicEndpoint, "/")
	presign := s3.NewPresignClient(api)
	if publicEndpoint != "" && publicEndpoint != strings.TrimRight(t.Endpoint, "/") {
		ext := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(publicEndpoint)
			o.UsePathStyle = t.PathStyle
		})
		presign = s3.NewPresignClient(ext)
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix == "" {
		prefix = service
	}
	timeout := cfg.Timeout.Or(defaultTimeout)
	c := &Client{api: api, presign: presign, bucket: t.Bucket, prefix: prefix, timeout: timeout}
	var privateCDN, publicCDN *CDN
	if cfg.CDN != nil {
		var err error
		privateCDN, publicCDN, err = cfg.CDN.open(prefix)
		if err != nil {
			return nil, err
		}
		if publicCDN != nil && t.PublicBucket == "" {
			return nil, fmt.Errorf("s3x: s3.cdn has public lines but no public bucket")
		}
		c.cdn = privateCDN
	}
	hctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := checkBucket(hctx, api, t.Bucket, prefix); err != nil {
		return nil, fmt.Errorf("s3x: bucket %q at %s: %w (does it exist, and may the keys list %s/?)", t.Bucket, t.Endpoint, err, prefix)
	}
	if t.PublicBucket != "" {
		if t.PublicBucket == t.Bucket {
			return nil, fmt.Errorf("s3x: the public bucket must not be the private one (%q): what is in it is readable by anyone", t.Bucket)
		}
		base := strings.TrimRight(t.PublicURL, "/")
		if base == "" {
			ep := publicEndpoint
			if ep == "" {
				ep = strings.TrimRight(t.Endpoint, "/")
			}
			base = publicBase(ep, t.PublicBucket, t.PathStyle)
		}
		if err := checkBucket(hctx, api, t.PublicBucket, prefix); err != nil {
			return nil, fmt.Errorf("s3x: public bucket %q at %s: %w (does it exist, and may the keys list %s/?)", t.PublicBucket, t.Endpoint, err, prefix)
		}
		c.public = &Client{api: api, presign: presign, bucket: t.PublicBucket, prefix: prefix, timeout: timeout, baseURL: base, cdn: publicCDN}
	}
	return c, nil
}

// checkBucket lists at most one key under the service's prefix: it fails
// on a missing bucket and on keys that may not touch the prefix, and needs
// nothing more than the service's own prefix. HeadBucket is a bucket-wide
// right that keys limited to a prefix do not have.
func checkBucket(ctx context.Context, api *s3.Client, bucket, prefix string) error {
	_, err := api.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix + "/"), MaxKeys: aws.Int32(1)})
	return err
}

// publicBase is where the objects of a bucket are read without a signature:
// "<endpoint>/<bucket>" in path style, "<scheme>://<bucket>.<host>" otherwise.
func publicBase(endpoint, bucket string, pathStyle bool) string {
	if pathStyle {
		return endpoint + "/" + bucket
	}
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		return u.Scheme + "://" + bucket + "." + u.Host
	}
	return endpoint + "/" + bucket
}

// Bucket and Prefix say where the files are.
func (c *Client) Bucket() string { return c.bucket }
func (c *Client) Prefix() string { return c.prefix }

// Public is the public bucket through the same prefix: files any browser
// may show. Put there what is for everyone; URL gives its address. Nil
// when the configuration has no public bucket (s3.public_bucket, or the
// datasource row's public_bucket param).
func (c *Client) Public() *Client { return c.public }

// IsPublic says whether this client is the public bucket.
func (c *Client) IsPublic() bool { return c.baseURL != "" }

// URL is the address of an object in the public bucket, what a response
// carries in a `<name>_url` field (the database keeps the key). Built from
// the configuration, so a change of domain or CDN changes nothing stored.
// "" on the private bucket: its files go out through PresignGet.
func (c *Client) URL(key string) string {
	if c.baseURL == "" || checkKey(key) != nil {
		return ""
	}
	full := c.full(key)
	parts := strings.Split(full, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return c.baseURL + "/" + strings.Join(parts, "/")
}

// Raw is the SDK client, for anything the methods below do not cover.
func (c *Client) Raw() *s3.Client { return c.api }

func (c *Client) full(key string) string {
	clean := strings.TrimLeft(key, "/")
	if c.prefix == "" {
		return clean
	}
	return c.prefix + "/" + clean
}

// checkKey refuses keys that a storage server, browser or CDN could resolve
// outside the service's prefix.
func checkKey(key string) error {
	for _, seg := range strings.Split(key, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("s3x: invalid key %q: dot segments are not allowed", key)
		}
	}
	return nil
}

func (c *Client) checkObjectKey(key string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if strings.TrimLeft(key, "/") == "" {
		return fmt.Errorf("s3x: object key is empty")
	}
	return nil
}

func (c *Client) listPrefix(dir string) string {
	clean := strings.Trim(dir, "/")
	if c.prefix == "" {
		if clean == "" {
			return ""
		}
		return clean + "/"
	}
	if clean == "" {
		return c.prefix + "/"
	}
	return c.prefix + "/" + clean + "/"
}

func rpcMethod(op string) string {
	switch op {
	case "put":
		return "PutObject"
	case "get":
		return "GetObject"
	case "stat":
		return "HeadObject"
	case "delete":
		return "DeleteObject"
	case "list":
		return "ListObjectsV2"
	case "presign_get":
		return "PresignGetObject"
	case "presign_put":
		return "PresignPutObject"
	case "range_get":
		return "GetObject"
	case "multipart_init":
		return "CreateMultipartUpload"
	case "presign_upload_part":
		return "PresignUploadPart"
	case "multipart_list":
		return "ListParts"
	case "multipart_complete":
		return "CompleteMultipartUpload"
	case "multipart_abort":
		return "AbortMultipartUpload"
	default:
		return op
	}
}

func (c *Client) do(ctx context.Context, op, key string, fn func(ctx context.Context) error) error {
	return c.run(ctx, op, key, true, fn)
}

func (c *Client) run(ctx context.Context, op, key string, withTimeout bool, fn func(ctx context.Context) error) error {
	fullKey := c.full(key)
	if op == "list" {
		fullKey = c.listPrefix(key)
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "s3."+op,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("rpc.system", "aws-api"),
			attribute.String("rpc.service", "S3"),
			semconv.RPCMethod(rpcMethod(op)),
			semconv.AWSS3Bucket(c.bucket),
			semconv.AWSS3Key(fullKey),
		))
	defer span.End()

	runCtx := ctx
	if withTimeout {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	start := time.Now()
	err := checkKey(key)
	if err == nil {
		err = fn(runCtx)
	}
	status := "ok"
	if err != nil {
		status = "error"
		if errors.Is(err, ErrNotFound) {
			status = "not_found"
		} else {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
	}
	metricsx.S3Requests.WithLabelValues(op, status).Inc()
	metricsx.S3Duration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	log := zlog.Ctx(ctx)
	if err != nil && status == "error" {
		log.Error("s3 "+op+" failed", zlog.Str("bucket", c.bucket), zlog.Str("key", fullKey), zlog.Dur("latency", time.Since(start)), zlog.Err(err))
	} else {
		log.Debug("s3 "+op, zlog.Str("bucket", c.bucket), zlog.Str("key", fullKey), zlog.Str("status", status), zlog.Dur("latency", time.Since(start)))
	}
	return err
}

// Put stores r under key with the content type. Keys are paths like
// "avatars/42.png", under the service's prefix. Use PutWithOptions to attach
// Cache-Control, Content-Disposition or user metadata.
func (c *Client) Put(ctx context.Context, key string, r io.Reader, contentType string) error {
	return c.PutWithOptions(ctx, key, r, contentType)
}

// PutWithOptions stores r under key with the content type and optional headers
// or user metadata.
func (c *Client) PutWithOptions(ctx context.Context, key string, r io.Reader, contentType string, opts ...PutOption) error {
	return c.do(ctx, "put", key, func(ctx context.Context) error {
		o, err := collectPutOptions(opts)
		if err != nil {
			return err
		}
		in := &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)), Body: r,
			CacheControl: optional(o.cacheControl), ContentDisposition: optional(o.contentDisposition), Metadata: o.metadata}
		if contentType != "" {
			in.ContentType = aws.String(contentType)
		}
		_, err = c.api.PutObject(ctx, in)
		return err
	})
}

// PutBytes is Put for a byte slice. Use PutBytesWithOptions to attach headers
// or user metadata.
func (c *Client) PutBytes(ctx context.Context, key string, data []byte, contentType string) error {
	return c.PutWithOptions(ctx, key, bytes.NewReader(data), contentType)
}

// PutBytesWithOptions is PutWithOptions for a byte slice.
func (c *Client) PutBytesWithOptions(ctx context.Context, key string, data []byte, contentType string, opts ...PutOption) error {
	return c.PutWithOptions(ctx, key, bytes.NewReader(data), contentType, opts...)
}

// Get returns the object's content (close it) and its metadata. Waiting for
// response headers is bounded by ctx and s3.timeout; each subsequent Read on
// the returned body has an idle timeout of s3.timeout and stops when ctx is
// canceled; Close releases the underlying request context.
func (c *Client) Get(ctx context.Context, key string) (io.ReadCloser, *Object, error) {
	return c.get(ctx, "get", key, nil)
}

// RangeGet reads bytes start through end, both inclusive. end -1 reads from
// start to the end of the object. The returned Object.Size is the number of
// bytes in the range. The body has the same timeouts as Get.
func (c *Client) RangeGet(ctx context.Context, key string, start, end int64) (io.ReadCloser, *Object, error) {
	if err := c.checkObjectKey(key); err != nil {
		return nil, nil, err
	}
	if start < 0 || end < -1 || (end != -1 && end < start) {
		return nil, nil, fmt.Errorf("s3x: invalid range %d-%d", start, end)
	}
	r := fmt.Sprintf("bytes=%d-", start)
	if end >= 0 {
		r += strconv.FormatInt(end, 10)
	}
	return c.get(ctx, "range_get", key, &byteRange{header: r, start: start, end: end})
}

type byteRange struct {
	header     string
	start, end int64
}

func (r *byteRange) check(out *s3.GetObjectOutput) error {
	cr := aws.ToString(out.ContentRange)
	spec, ok := strings.CutPrefix(cr, "bytes ")
	span, total, ok2 := strings.Cut(spec, "/")
	a, b, ok3 := strings.Cut(span, "-")
	start, err1 := strconv.ParseInt(a, 10, 64)
	end, err2 := strconv.ParseInt(b, 10, 64)
	if !ok || !ok2 || !ok3 || err1 != nil || err2 != nil || total == "" || start != r.start || end < start || (r.end >= 0 && end > r.end) {
		return fmt.Errorf("s3x: storage did not honor range %q (Content-Range %q)", r.header, cr)
	}
	if out.ContentLength != nil && *out.ContentLength != end-start+1 {
		return fmt.Errorf("s3x: storage returned inconsistent length for range %q", r.header)
	}
	return nil
}

func (c *Client) get(ctx context.Context, op, key string, r *byteRange) (io.ReadCloser, *Object, error) {
	var body io.ReadCloser
	var obj *Object
	err := c.run(ctx, op, key, false, func(spanCtx context.Context) error {
		reqCtx, cancelReq := context.WithCancelCause(spanCtx)
		hdrTimer := time.AfterFunc(c.timeout, func() {
			cancelReq(context.DeadlineExceeded)
		})
		in := &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key))}
		if r != nil {
			in.Range = aws.String(r.header)
		}
		out, err := c.api.GetObject(reqCtx, in)
		stopped := hdrTimer.Stop()
		if err != nil {
			cause := context.Cause(reqCtx)
			cancelReq(nil)
			if errors.Is(cause, context.DeadlineExceeded) && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return context.DeadlineExceeded
			}
			return mapErr(err)
		}
		if !stopped && reqCtx.Err() != nil {
			_ = out.Body.Close()
			cause := context.Cause(reqCtx)
			cancelReq(nil)
			if cause != nil {
				return cause
			}
			return reqCtx.Err()
		}
		if r != nil {
			if err := r.check(out); err != nil {
				_ = out.Body.Close()
				cancelReq(nil)
				return err
			}
		}
		body = &timedBody{rc: out.Body, ctx: reqCtx, cancel: cancelReq, timeout: c.timeout}
		obj = &Object{Key: key, Size: aws.ToInt64(out.ContentLength), ContentType: aws.ToString(out.ContentType), LastModified: aws.ToTime(out.LastModified), ETag: aws.ToString(out.ETag),
			CacheControl: aws.ToString(out.CacheControl), ContentDisposition: aws.ToString(out.ContentDisposition), Metadata: out.Metadata, ContentRange: aws.ToString(out.ContentRange)}
		return nil
	})
	return body, obj, err
}

type timedBody struct {
	rc      io.ReadCloser
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timeout time.Duration
	once    sync.Once
}

func (b *timedBody) Read(p []byte) (int, error) {
	timer := time.AfterFunc(b.timeout, func() {
		b.cancel(context.DeadlineExceeded)
	})
	n, err := b.rc.Read(p)
	timer.Stop()
	if err != nil && errors.Is(err, context.Canceled) && errors.Is(context.Cause(b.ctx), context.DeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	return n, err
}

func (b *timedBody) Close() error {
	err := b.rc.Close()
	b.once.Do(func() { b.cancel(nil) })
	return err
}

// GetBytes is Get for small objects; the entire download (headers and body)
// must finish within s3.timeout and ctx's deadline.
func (c *Client) GetBytes(ctx context.Context, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	body, _, err := c.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	return io.ReadAll(body)
}

// Stat returns the metadata without the content; ErrNotFound when absent.
func (c *Client) Stat(ctx context.Context, key string) (*Object, error) {
	var obj *Object
	err := c.do(ctx, "stat", key, func(ctx context.Context) error {
		out, err := c.api.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key))})
		if err != nil {
			return mapErr(err)
		}
		obj = &Object{Key: key, Size: aws.ToInt64(out.ContentLength), ContentType: aws.ToString(out.ContentType), LastModified: aws.ToTime(out.LastModified), ETag: aws.ToString(out.ETag),
			CacheControl: aws.ToString(out.CacheControl), ContentDisposition: aws.ToString(out.ContentDisposition), Metadata: out.Metadata}
		return nil
	})
	return obj, err
}

// Delete removes the object; deleting what is not there is not an error.
func (c *Client) Delete(ctx context.Context, key string) error {
	return c.do(ctx, "delete", key, func(ctx context.Context) error {
		_, err := c.api.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key))})
		return err
	})
}

// List returns the keys under dir (relative to the service's prefix; "" or "/"
// lists the service's root), paginating up to limit objects (limit <= 0
// defaults to 1000).
func (c *Client) List(ctx context.Context, dir string, limit int) ([]Object, error) {
	var out []Object
	err := c.do(ctx, "list", dir, func(ctx context.Context) error {
		capLimit := limit
		if capLimit <= 0 {
			capLimit = 1000
		}
		p := c.listPrefix(dir)
		trim := ""
		if c.prefix != "" {
			trim = c.prefix + "/"
		}
		var token *string
		for len(out) < capLimit {
			rem := capLimit - len(out)
			pageSize := int32(1000)
			if rem < 1000 {
				pageSize = int32(rem)
			}
			res, err := c.api.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket:            aws.String(c.bucket),
				Prefix:            aws.String(p),
				MaxKeys:           aws.Int32(pageSize),
				ContinuationToken: token,
			})
			if err != nil {
				return err
			}
			for _, o := range res.Contents {
				out = append(out, Object{
					Key:          strings.TrimPrefix(aws.ToString(o.Key), trim),
					Size:         aws.ToInt64(o.Size),
					LastModified: aws.ToTime(o.LastModified),
					ETag:         aws.ToString(o.ETag),
				})
				if len(out) >= capLimit {
					break
				}
			}
			if len(res.Contents) == 0 || !aws.ToBool(res.IsTruncated) || res.NextContinuationToken == nil || *res.NextContinuationToken == "" {
				break
			}
			token = res.NextContinuationToken
		}
		return nil
	})
	return out, err
}

// PresignGet returns a URL from which anyone can download the object for
// ttl: what a client gets instead of the file going through the service.
func (c *Client) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	var u string
	err := c.do(ctx, "presign_get", key, func(ctx context.Context) error {
		req, err := c.presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key))}, s3.WithPresignExpires(ttl))
		if err != nil {
			return err
		}
		u = req.URL
		return nil
	})
	return u, err
}

// PresignPut returns a URL a client can PUT the file to directly for ttl,
// with the content type it must send. To attach PutOption values (which add
// signed headers the client must send), use PresignPutRequest.
func (c *Client) PresignPut(ctx context.Context, key, contentType string, ttl time.Duration) (string, error) {
	var u string
	err := c.do(ctx, "presign_put", key, func(ctx context.Context) error {
		in := &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key))}
		if contentType != "" {
			in.ContentType = aws.String(contentType)
		}
		req, err := c.presign.PresignPutObject(ctx, in, s3.WithPresignExpires(ttl))
		if err != nil {
			return err
		}
		u = req.URL
		return nil
	})
	return u, err
}

func mapErr(err error) error {
	var nf *types.NotFound
	var nk *types.NoSuchKey
	if errors.As(err, &nf) || errors.As(err, &nk) {
		return ErrNotFound
	}
	var re interface{ HTTPStatusCode() int }
	if errors.As(err, &re) && re.HTTPStatusCode() == 404 {
		return ErrNotFound
	}
	return err
}

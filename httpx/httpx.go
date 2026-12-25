// Package httpx is how a service calls an external HTTP API (a sports data
// vendor, a payment gateway): resty underneath, and around it what every
// such call must have and no colleague should write twice: a base URL and
// headers from the configuration (secrets from the environment), a timeout,
// retries only where they are safe, the trace of the request carried on,
// one log record per call with the trace_id and nothing secret in it, and
// metrics. A service lists its providers under `providers:`; the Runtime
// opens them; `rt.Provider("odds-feed")` is the client.
package httpx

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-resty/resty/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// Provider is one entry of the `providers:` section: an external API this
// service calls.
type Provider struct {
	// BaseURL is the scheme and host (and a path prefix if the vendor has
	// one): "https://api.vendor.com". Required.
	BaseURL string `yaml:"base_url"`
	// Timeout for one attempt, connect to last byte. Default 5s.
	Timeout config.Duration `yaml:"timeout"`
	// Retries after a failed attempt. Default 2. Only network errors, 429
	// and 5xx are retried, and only idempotent requests (GET, HEAD, OPTIONS,
	// PUT, DELETE): a POST is never sent twice by the framework, because
	// "pay out 100" twice is two payouts. Retries wait 200ms, 400ms, ...
	Retries *int `yaml:"retries"`
	// Headers sent with every request: the vendor's API key, usually
	// "X-Api-Key: ${ODDS_FEED_API_KEY}", so the secret is in the environment.
	Headers map[string]string `yaml:"headers"`
	// Insecure skips TLS verification. Only for a vendor's sandbox with a
	// self-signed certificate.
	Insecure bool `yaml:"insecure"`
	// DenyPrivateHosts refuses to connect to a loopback, private (RFC 1918,
	// CGNAT), link-local (the cloud metadata address included), multicast
	// or unspecified address, judged on the address the dialer resolved, so
	// a name that points into the cluster is refused like a literal 10.x.
	// For a provider whose request URL comes from data (a payment channel's
	// gateway address entered in the back office): without it, whoever can
	// edit that address can make this service call, signed, anything it can
	// reach. Off by default. When enabled, environment proxies (HTTP_PROXY,
	// HTTPS_PROXY) are disabled for this provider so the dialer always
	// resolves and judges the target host directly.
	DenyPrivateHosts bool `yaml:"deny_private_hosts"`
	// MaxResponseBytes caps how much of a response body is read into memory,
	// bytes. Default 10 MiB. A negative value disables the cap (for a large
	// file download); streaming requests (SetDoNotParseResponse or
	// GetClient) are not buffered by resty and are not capped.
	MaxResponseBytes int64 `yaml:"max_response_bytes"`
	// MaxConcurrent calls in flight to this provider; further calls wait
	// (within their timeout) for a slot. Default 64. 0 means no limit.
	MaxConcurrent *int `yaml:"max_concurrent"`
	// BreakerFailures: after this many consecutive failed attempts (network
	// error, 429, 5xx) the circuit opens and calls fail at once with
	// ErrCircuitOpen for breaker_open_for, then one probe is let through.
	// Default 5. 0 disables the breaker.
	BreakerFailures *int `yaml:"breaker_failures"`
	// BreakerOpenFor is how long the circuit stays open. Default 30s.
	BreakerOpenFor config.Duration `yaml:"breaker_open_for"`
	// Auth is how requests are authenticated: bearer, basic, hmac-sha256,
	// oauth2 (client credentials) from configuration, or custom with a
	// Signer the integration sets (UseSigner). Secrets are ${ENV} values.
	Auth Auth `yaml:"auth"`
	// Callback is how this provider calls us back (payment results, event
	// settlements): how to verify the call, which field is the event id.
	// webhookx.Handle uses it.
	Callback Callback `yaml:"callback"`
	// Debug prints every request and response, headers and bodies, to the
	// log at debug level. Honoured on a developer's machine only
	// (APP_ENV local): in a deployment it is ignored with a warning,
	// because bodies carry secrets and personal data.
	Debug bool `yaml:"debug"`
}

// The worst case of one call is (retries + 1) attempts, each up to
// timeout, plus the waits between them (200ms, 400ms, ... up to 2s): with
// the defaults about 16s. A handler that cannot wait that long gives its
// ctx a deadline; the call stops when the ctx does.

const (
	defaultTimeout          = 5 * time.Second
	defaultRetries          = 2
	defaultMaxConcurrent    = 64
	defaultBreakerFailures  = 5
	defaultBreakerOpenFor   = 30 * time.Second
	defaultMaxResponseBytes = 10 << 20
	maxRedirects            = 10
)

// ErrResponseTooLarge: the provider's response body exceeded
// max_response_bytes (default 10 MiB).
var ErrResponseTooLarge = resty.ErrResponseBodyTooLarge

func (p Provider) maxResponseBytes() int64 {
	if p.MaxResponseBytes == 0 {
		return defaultMaxResponseBytes
	}
	if p.MaxResponseBytes < 0 {
		return 0
	}
	return p.MaxResponseBytes
}

func (p Provider) maxConcurrent() int {
	if p.MaxConcurrent == nil {
		return defaultMaxConcurrent
	}
	return max(0, *p.MaxConcurrent)
}

func (p Provider) breakerFailures() int {
	if p.BreakerFailures == nil {
		return defaultBreakerFailures
	}
	return max(0, *p.BreakerFailures)
}

func (p Provider) retries() int {
	if p.Retries == nil {
		return defaultRetries
	}
	return max(0, *p.Retries)
}

// Validate checks one provider's entry.
func (p Provider) Validate(name string) error {
	u, err := url.Parse(p.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("httpx: providers.%s.base_url %q: must be http(s)://host[/prefix]", name, p.BaseURL)
	}
	if p.Timeout < 0 {
		return fmt.Errorf("httpx: providers.%s.timeout %s: must not be negative", name, time.Duration(p.Timeout))
	}
	if p.BreakerOpenFor < 0 {
		return fmt.Errorf("httpx: providers.%s.breaker_open_for %s: must not be negative", name, time.Duration(p.BreakerOpenFor))
	}
	if p.Retries != nil && *p.Retries < 0 {
		return fmt.Errorf("httpx: providers.%s.retries %d: must not be negative", name, *p.Retries)
	}
	if p.MaxConcurrent != nil && *p.MaxConcurrent < 0 {
		return fmt.Errorf("httpx: providers.%s.max_concurrent %d: must not be negative", name, *p.MaxConcurrent)
	}
	if p.BreakerFailures != nil && *p.BreakerFailures < 0 {
		return fmt.Errorf("httpx: providers.%s.breaker_failures %d: must not be negative", name, *p.BreakerFailures)
	}
	for k, v := range p.Headers {
		if strings.TrimSpace(v) == "" {
			return fmt.Errorf("httpx: providers.%s.headers.%s is empty (is its environment variable set?)", name, k)
		}
	}
	if err := p.Auth.Validate(name); err != nil {
		return err
	}
	return p.Callback.Validate(name)
}

// Client is the client of one provider. It is a *resty.Client: use R() for
// anything resty can do, or the two helpers for the common case.
type Client struct {
	*resty.Client
	Name    string
	base    *url.URL
	auth    *authTransport
	secrets atomic.Pointer[[]string] // see Secret
}

// Secret registers values that must never reach the log store or the trace
// store through this client: a token the vendor wants in the URL path
// (Telegram's /bot<token>/sendMessage), an account id in the host name.
// Query values are masked anyway (see redact.go); this covers secrets
// anywhere else in the URL. Call it once, right after New; it returns the
// client for chaining.
//
// Secret 登记绝不能进日志库和 trace 库的值：厂商要求放在 URL 路径里的 token（Telegram 的
// /bot<token>/sendMessage）、放在域名里的账号。查询参数的值本来就会打码（见 redact.go），
// 这里管的是 URL 其他位置的密钥。New 之后调一次，返回客户端本身方便链式写。
func (c *Client) Secret(values ...string) *Client {
	var keep []string
	if cur := c.secrets.Load(); cur != nil {
		keep = append(keep, *cur...)
	}
	for _, v := range values {
		if v == "" {
			continue
		}
		keep = append(keep, v)
		if e := url.PathEscape(v); e != v {
			keep = append(keep, e)
		}
		if e := url.QueryEscape(v); e != v {
			keep = append(keep, e)
		}
	}
	c.secrets.Store(&keep)
	return c
}

// redactSecrets masks the registered secrets in s (not the query values).
func (c *Client) redactSecrets(s string) string {
	cur := c.secrets.Load()
	if cur == nil {
		return s
	}
	for _, v := range *cur {
		s = strings.ReplaceAll(s, v, "***")
	}
	return s
}

// redact masks query values and the registered secrets in s. Everything
// this client logs or returns passes through here.
func (c *Client) redact(s string) string { return c.redactSecrets(redactQuery(s)) }

// Redact masks query parameter values and any secrets registered with Secret
// in err's message, keeping the underlying error reachable through Unwrap for
// errors.Is and errors.As. GetJSON and PostJSON redact their errors already;
// callers that use R() or GetClient() directly can pass returned errors
// through Redact before logging or wrapping them.
//
// Redact 把 err 文本里的查询参数值和 Secret 登记的密钥打码，原错误仍可经 Unwrap 被 errors.Is / errors.As 识别。
// GetJSON 和 PostJSON 已经对返回错误做过脱敏；直接用 R() 或 GetClient() 的调用方可在打日志或向上返回前调一次 Redact。
func (c *Client) Redact(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	clean := c.redact(msg)
	if clean == msg {
		return err
	}
	return &redactedError{msg: clean, cause: err}
}

func (c *Client) redactErr(err error) error { return c.Redact(err) }

// maskTransport hands the span (otelhttp: span name, url.full) a copy of the
// request whose URL has query values and the registered secrets masked, and
// remembers the real URL in the context; unmaskTransport puts it back right
// before the wire. The vendor sees the real URL, the trace store never does.
//
// maskTransport 给 span（otelhttp：span 名、url.full）看的是查询值和登记密钥都打了码的
// URL 副本，真 URL 记在 context 里；unmaskTransport 在上线路前换回来。厂商看到真 URL，
// trace 库看不到。
type maskTransport struct {
	c    *Client
	next http.RoundTripper
}

type realURLKey struct{}

func (m maskTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	u := *r.URL
	u.Path, u.RawPath, u.Host = m.c.redactSecrets(u.Path), m.c.redactSecrets(u.RawPath), m.c.redactSecrets(u.Host)
	if u.RawQuery != "" {
		u.RawQuery = m.c.redact("?" + u.RawQuery)[1:]
	}
	if u.String() == r.URL.String() {
		return m.next.RoundTrip(r)
	}
	r2 := r.Clone(context.WithValue(r.Context(), realURLKey{}, r.URL))
	r2.URL = &u
	return m.next.RoundTrip(r2)
}

type unmaskTransport struct{ next http.RoundTripper }

func (m unmaskTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	real, ok := r.Context().Value(realURLKey{}).(*url.URL)
	if !ok {
		return m.next.RoundTrip(r)
	}
	r2 := r.Clone(r.Context()) // keeps what otelhttp added (traceparent)
	r2.URL = real
	return m.next.RoundTrip(r2)
}

// New builds the client of one provider. Every call through it gets: the
// timeout, the retries (see Provider.Retries), a client span with the
// trace carried in the request (W3C traceparent), one log record with the
// trace_id (method, path without the query string, status, latency,
// attempt; never headers or bodies), and the http_client_* metrics.
func New(name string, p Provider) (*Client, error) {
	if err := p.Validate(name); err != nil {
		return nil, err
	}
	base, _ := url.Parse(p.BaseURL)
	timeout := p.Timeout.Or(defaultTimeout)
	c := &Client{Name: name, base: base}
	// resty -> auth (sign each attempt) -> guard (concurrency, breaker) -> mask (secrets out of the URL)
	//   -> otelhttp (span) -> unmask (real URL back) -> pooled transport
	pool := newTransport(p)
	traced := otelhttp.NewTransport(unmaskTransport{pool},
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method + " " + name + " " + r.URL.Path }),
		otelhttp.WithSpanOptions(trace.WithAttributes(attribute.String("peer.service", name))))
	auth := newAuthTransport(name, base, timeout, p.Auth, newGuard(name, p, maskTransport{c, traced}))
	hc := &http.Client{
		Transport:     auth,
		CheckRedirect: newRedirectPolicy(p),
		Timeout:       timeout,
	}
	rc := resty.NewWithClient(hc).
		SetBaseURL(p.BaseURL).
		SetHeaders(p.Headers).
		SetRetryCount(p.retries()).
		SetRetryWaitTime(200 * time.Millisecond).
		SetRetryMaxWaitTime(2 * time.Second).
		SetRetryResetReaders(true).
		SetLogger(restyLogger{c}).
		OnBeforeRequest(prepareReaderRetry).
		AddRetryCondition(retryCondition)
	if limit := p.maxResponseBytes(); limit > 0 {
		if limit > int64(math.MaxInt) {
			limit = int64(math.MaxInt)
		}
		rc.SetResponseBodyLimit(int(limit))
	}
	c.Client, c.auth = rc, auth
	rc.OnAfterResponse(c.afterResponse)
	rc.OnError(c.onError)
	if p.Debug {
		if config.IsLocal() {
			rc.SetDebug(true)
			zlog.Warn("provider debug on: requests and responses, headers and bodies, are logged", zlog.Str("provider", name))
		} else {
			zlog.Warn("providers."+name+".debug is ignored outside the local environment: bodies carry secrets", zlog.Str("provider", name))
		}
	}
	return c, nil
}

type bodySeekState struct {
	offset int64
	ok     bool
}

type bodySeekKey struct{}

// prepareReaderRetry records an io.ReadSeeker body's initial offset before
// attempt 1 and rewinds it before each retry attempt.
func prepareReaderRetry(_ *resty.Client, req *resty.Request) error {
	if req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	rs, ok := req.Body.(io.ReadSeeker)
	if !ok {
		return nil
	}
	if req.Attempt <= 1 {
		off, err := rs.Seek(0, io.SeekCurrent)
		st := bodySeekState{offset: off, ok: err == nil}
		req.SetContext(context.WithValue(req.Context(), bodySeekKey{}, st))
		return nil
	}
	st, has := req.Context().Value(bodySeekKey{}).(bodySeekState)
	if !has || !st.ok {
		return nil
	}
	_, err := rs.Seek(st.offset, io.SeekStart)
	return err
}

// retryCondition: a network error, 429 or 5xx, and only for an idempotent
// method whose body can be replayed. resty's own default conditions are not
// used (they would retry a POST on a network error).
func retryCondition(r *resty.Response, err error) bool {
	if errors.Is(err, ErrCircuitOpen) || errors.Is(err, ErrTooManyInFlight) ||
		errors.Is(err, ErrResponseTooLarge) || errors.Is(err, ErrPrivateHost) ||
		errors.Is(err, ErrNoSigner) {
		return false // asking again at once is pointless
	}
	if r == nil || r.Request == nil {
		return false
	}
	if errors.Is(r.Request.Context().Err(), context.Canceled) {
		return false
	}
	switch r.Request.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
	default:
		return false
	}
	shouldRetry := err != nil || r.StatusCode() == http.StatusTooManyRequests || r.StatusCode() >= 500
	if !shouldRetry {
		return false
	}
	if r.Request.Body != nil && r.Request.Body != http.NoBody {
		if _, isReader := r.Request.Body.(io.Reader); isReader {
			rs, ok := r.Request.Body.(io.ReadSeeker)
			if !ok {
				return false
			}
			off := int64(0)
			if st, has := r.Request.Context().Value(bodySeekKey{}).(bodySeekState); has {
				if !st.ok {
					return false
				}
				off = st.offset
			}
			if _, seekErr := rs.Seek(off, io.SeekStart); seekErr != nil {
				return false
			}
		}
	}
	return true
}

// newRedirectPolicy builds the default CheckRedirect on the underlying
// *http.Client: non-GET/HEAD requests never follow redirects; GET/HEAD follow
// up to 10 hops and strip credentials and configured provider headers whenever
// a redirect crosses hosts or downgrades https to http.
func newRedirectPolicy(p Provider) func(*http.Request, []*http.Request) error {
	var extraHeaders []string
	for k := range p.Headers {
		extraHeaders = append(extraHeaders, k)
	}
	for _, k := range []string{p.Auth.Header, p.Auth.TimestampHeader, "X-Signature", "X-Timestamp"} {
		if k != "" {
			extraHeaders = append(extraHeaders, k)
		}
	}
	return func(req *http.Request, via []*http.Request) error {
		if len(via) == 0 || (via[0].Method != http.MethodGet && via[0].Method != http.MethodHead) {
			return http.ErrUseLastResponse
		}
		if len(via) >= maxRedirects {
			return errors.New("stopped after 10 redirects")
		}
		untrusted := false
		prev := via[0].URL
		for _, hop := range append(via[1:], req) {
			if canonicalHost(hop.URL) != canonicalHost(via[0].URL) || canonicalHost(hop.URL) != canonicalHost(prev) {
				untrusted = true
				break
			}
			if strings.EqualFold(prev.Scheme, "https") && !strings.EqualFold(hop.URL.Scheme, "https") {
				untrusted = true
				break
			}
			prev = hop.URL
		}
		if untrusted {
			for _, k := range []string{"Authorization", "Www-Authenticate", "Cookie", "Cookie2", "Proxy-Authorization", "Proxy-Authenticate"} {
				req.Header.Del(k)
			}
			for _, k := range extraHeaders {
				req.Header.Del(k)
			}
		}
		return nil
	}
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(a.Scheme, b.Scheme) && canonicalHost(a) == canonicalHost(b)
}

func canonicalHost(u *url.URL) string {
	if u == nil {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (port == "80" && strings.EqualFold(u.Scheme, "http")) || (port == "443" && strings.EqualFold(u.Scheme, "https")) {
		port = ""
	}
	if port != "" {
		return net.JoinHostPort(host, port)
	}
	return host
}

func (c *Client) afterResponse(_ *resty.Client, r *resty.Response) error {
	c.record(r.Request, r.StatusCode(), r.Time(), nil)
	return nil
}

func (c *Client) onError(req *resty.Request, err error) {
	var status int
	var took time.Duration
	if re, ok := err.(*resty.ResponseError); ok && re.Response != nil {
		status, took = re.Response.StatusCode(), re.Response.Time()
	}
	c.record(req, status, took, err)
}

// record is the log record and the metrics of one call (the final
// attempt; retries are visible as attempt > 1).
func (c *Client) record(req *resty.Request, status int, took time.Duration, err error) {
	path := req.URL
	if req.RawRequest != nil && req.RawRequest.URL != nil {
		path = req.RawRequest.URL.Path
	}
	path = c.redact(path)
	statusLabel := "error"
	if status > 0 {
		statusLabel = strconv.Itoa(status)
	}
	metricsx.HTTPClientRequests.WithLabelValues(c.Name, req.Method, statusLabel).Inc()
	metricsx.HTTPClientDuration.WithLabelValues(c.Name, req.Method).Observe(took.Seconds())
	fields := []zlog.Field{zlog.Str("provider", c.Name), zlog.Str("method", req.Method), zlog.Str("path", path),
		zlog.Int("status", status), zlog.Dur("latency", took), zlog.Int("attempt", req.Attempt)}
	log := zlog.Ctx(req.Context())
	switch {
	case err != nil:
		log.Error("http call failed", append(fields, zlog.Err(c.redactErr(err)))...)
	case status >= 500:
		log.Error("http call", fields...)
	case status >= 400:
		log.Warn("http call", fields...)
	default:
		log.Info("http call", fields...)
	}
}

// GetJSON does GET path and decodes a 2xx JSON body into out. A non-2xx
// status is a *StatusError with the status and the first bytes of the body.
func (c *Client) GetJSON(ctx context.Context, path string, out any) error {
	return c.do(ctx, http.MethodGet, path, nil, out)
}

// PostJSON does POST path with body as JSON and decodes a 2xx JSON body
// into out (nil to ignore it). Never retried by the framework.
func (c *Client) PostJSON(ctx context.Context, path string, body, out any) error {
	return c.do(ctx, http.MethodPost, path, body, out)
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	r := c.R().SetContext(ctx).SetHeader("Accept", "application/json")
	if body != nil {
		r.SetBody(body).SetHeader("Content-Type", "application/json")
	}
	resp, err := r.Execute(method, path)
	// What goes back to the caller has query values masked (see redact.go):
	// the caller will log it, and the key is in the query.
	//
	// 返回给调用方的错误里查询参数的值已打码（见 redact.go）：调用方会把它记进日志，而 key 就在查询串里。
	safePath := c.redact(path)
	if err != nil {
		if errors.Is(err, ErrResponseTooLarge) && resp != nil && !resp.IsSuccess() {
			return &StatusError{
				Provider: c.Name,
				Method:   method,
				Path:     safePath,
				Status:   resp.StatusCode(),
				Body:     "response body exceeded max_response_bytes",
				err:      err,
			}
		}
		return fmt.Errorf("httpx: %s %s %s: %w", c.Name, method, safePath, c.Redact(err))
	}
	if !resp.IsSuccess() {
		return &StatusError{Provider: c.Name, Method: method, Path: safePath, Status: resp.StatusCode(), Body: c.redact(clipBody(resp.Body(), 512))}
	}
	// Decoded here, not by resty's SetResult, which only decodes when the
	// vendor sets a JSON content type; many do not.
	if out != nil && len(resp.Body()) > 0 {
		if err := json.Unmarshal(resp.Body(), out); err != nil {
			return fmt.Errorf("httpx: %s %s %s: decode %T: %w", c.Name, method, safePath, out, err)
		}
	}
	return nil
}

// StatusError: the provider answered, with a status that is not 2xx. Path
// and Body have query values masked (a vendor's error page often echoes the
// request URL).
type StatusError struct {
	Provider, Method, Path string
	Status                 int
	Body                   string
	err                    error
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("httpx: %s %s %s: status %d: %s", e.Provider, e.Method, e.Path, e.Status, e.Body)
}

func (e *StatusError) Unwrap() error { return e.err }

func clipBody(b []byte, n int) string {
	b = bytes.TrimSpace(b)
	if len(b) > n {
		return string(b[:n]) + "..."
	}
	return string(b)
}

// restyLogger routes what resty itself says to zlog, under the provider.
// resty prints the error of every failed attempt, and net/http's errors
// carry the full URL, so the line is redacted first.
//
// resty 会把每次失败尝试的错误打出来，而 net/http 的错误带完整 URL，所以先脱敏再记。
type restyLogger struct{ c *Client }

func (l restyLogger) Errorf(f string, v ...any) { zlog.Error(l.line(f, v...)) }
func (l restyLogger) Warnf(f string, v ...any)  { zlog.Warn(l.line(f, v...)) }
func (l restyLogger) Debugf(f string, v ...any) { zlog.Debug(l.line(f, v...)) }

func (l restyLogger) line(f string, v ...any) string {
	return l.c.redact("resty[" + l.c.Name + "]: " + fmt.Sprintf(f, v...))
}

func insecureTLS() *tls.Config { return &tls.Config{InsecureSkipVerify: true} } //nolint:gosec // opted in per provider, sandboxes only

package httpx

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// Auth is the `auth:` entry of a provider: how every request proves who we
// are. The common schemes are configuration; a vendor's own scheme is a
// Signer the integration code sets with Client.UseSigner.
type Auth struct {
	// Type: "" (none; static headers only), "bearer", "basic",
	// "hmac-sha256", "oauth2" (client credentials), "custom" (UseSigner).
	Type string `yaml:"type"`

	// bearer: Authorization: Bearer <Token>.
	Token string `yaml:"token"`

	// basic: Authorization: Basic base64(Username:Password).
	Username string `yaml:"username"`
	Password string `yaml:"password"`

	// hmac-sha256: Header = encode(HMAC-SHA256(Secret, Payload)), where
	// Payload is a template with {method} {path} {query} {timestamp} {body}
	// and \n for a newline. Default "{method}\n{path}\n{timestamp}\n{body}".
	// The timestamp (unix seconds) is also sent in TimestampHeader so the
	// vendor can verify. Encoding "hex" (default) or "base64".
	Secret          string `yaml:"secret"`
	Header          string `yaml:"header"`           // default X-Signature
	TimestampHeader string `yaml:"timestamp_header"` // default X-Timestamp; "" with no {timestamp} in Payload sends none
	Payload         string `yaml:"payload"`
	Encoding        string `yaml:"encoding"`

	// oauth2: the client-credentials flow. The token is fetched from
	// TokenURL with ClientID / ClientSecret, cached, and refreshed before
	// it expires; the request gets Authorization: Bearer <token>.
	TokenURL     string   `yaml:"token_url"`
	ClientID     string   `yaml:"client_id"`
	ClientSecret string   `yaml:"client_secret"`
	Scopes       []string `yaml:"scopes"`
}

// Signer signs one request a vendor's own way: it reads the method, URL,
// headers and body (already read for it; the request's Body is intact) and
// sets whatever headers the vendor wants. It runs on every attempt, so a
// timestamp is fresh on a retry. Secrets come from the environment through
// the integration's own configuration, never from code.
type Signer interface {
	Sign(req *http.Request, body []byte) error
}

// SignerFunc adapts a function to Signer.
type SignerFunc func(req *http.Request, body []byte) error

func (f SignerFunc) Sign(req *http.Request, body []byte) error { return f(req, body) }

// ErrNoSigner: auth.type is custom and no Signer was set with UseSigner.
var ErrNoSigner = errors.New("httpx: auth.type custom but no signer set; call rt.Provider(name).UseSigner(...) in app.Setup")

const defaultHMACPayload = "{method}\n{path}\n{timestamp}\n{body}"

// Validate checks the auth entry for the fields its type needs.
func (a Auth) Validate(name string) error {
	need := func(fields ...[2]string) error {
		for _, f := range fields {
			if strings.TrimSpace(f[1]) == "" {
				return fmt.Errorf("httpx: providers.%s.auth.%s is required for type %s (is its environment variable set?)", name, f[0], a.Type)
			}
		}
		return nil
	}
	hasStaticFields := a.Token != "" || a.Username != "" || a.Password != "" ||
		a.Secret != "" || a.Header != "" || a.TimestampHeader != "" || a.Payload != "" || a.Encoding != "" ||
		a.TokenURL != "" || a.ClientID != "" || a.ClientSecret != "" || len(a.Scopes) > 0
	switch a.Type {
	case "":
		if hasStaticFields {
			return fmt.Errorf("httpx: providers.%s.auth.type is empty but auth fields are set", name)
		}
		return nil
	case "custom":
		if hasStaticFields {
			return fmt.Errorf("httpx: providers.%s.auth: type custom uses UseSigner, not static auth fields", name)
		}
		return nil
	case "bearer":
		return need([2]string{"token", a.Token})
	case "basic":
		return need([2]string{"username", a.Username}, [2]string{"password", a.Password})
	case "hmac-sha256":
		if a.Encoding != "" && a.Encoding != "hex" && a.Encoding != "base64" {
			return fmt.Errorf("httpx: providers.%s.auth.encoding %q: hex or base64", name, a.Encoding)
		}
		return need([2]string{"secret", a.Secret})
	case "oauth2":
		if err := need([2]string{"token_url", a.TokenURL}, [2]string{"client_id", a.ClientID}, [2]string{"client_secret", a.ClientSecret}); err != nil {
			return err
		}
		u, err := url.Parse(a.TokenURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("httpx: providers.%s.auth.token_url %q: must be http(s)://host[/path]", name, a.TokenURL)
		}
		return nil
	}
	return fmt.Errorf("httpx: providers.%s.auth.type %q: one of bearer, basic, hmac-sha256, oauth2, custom", name, a.Type)
}

// authTransport is the RoundTripper that signs each attempt. It sits
// between resty and the guard, so raw R() calls and retries are signed too.
// Only requests targeting the provider's own scheme and host are signed: a
// cross-host or scheme-downgraded hop never receives credentials.
type authTransport struct {
	name   string
	base   *url.URL
	auth   Auth
	next   http.RoundTripper
	signer atomic.Pointer[Signer]
	oauth  *oauthTokenSource
}

func newAuthTransport(name string, base *url.URL, timeout time.Duration, a Auth, next http.RoundTripper) *authTransport {
	t := &authTransport{name: name, base: base, auth: a, next: next}
	if a.Type == "oauth2" {
		t.oauth = newOAuthTokenSource(a, timeout, next)
	}
	return t
}

func (t *authTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.auth.Type == "" {
		return t.next.RoundTrip(req)
	}
	if t.auth.Type == "custom" && t.signer.Load() == nil {
		return nil, ErrNoSigner
	}
	if !sameOrigin(req.URL, t.base) {
		return t.next.RoundTrip(req)
	}
	r2 := req.Clone(req.Context())
	switch t.auth.Type {
	case "bearer":
		r2.Header.Set("Authorization", "Bearer "+t.auth.Token)
	case "basic":
		r2.SetBasicAuth(t.auth.Username, t.auth.Password)
	case "oauth2":
		tok, err := t.oauth.token(req.Context())
		if err != nil {
			return nil, fmt.Errorf("httpx: %s: oauth2 token: %w", t.name, err)
		}
		tok.SetAuthHeader(r2)
	case "hmac-sha256":
		body, err := readBody(req, r2)
		if err != nil {
			return nil, err
		}
		t.signHMAC(r2, body)
	case "custom":
		s := t.signer.Load()
		if s == nil {
			return nil, ErrNoSigner
		}
		body, err := readBody(req, r2)
		if err != nil {
			return nil, err
		}
		if err := (*s).Sign(r2, body); err != nil {
			return nil, fmt.Errorf("httpx: %s: sign: %w", t.name, err)
		}
	}
	return t.next.RoundTrip(r2)
}

type oauthCall struct {
	done     chan struct{}
	cancel   context.CancelCauseFunc
	waiters  int
	timedOut bool
	tok      *oauth2.Token
	err      error
}

// oauthTokenSource caches the OAuth2 token, deduplicates concurrent refreshes
// so one caller's cancellation does not abort other waiters, bounds each
// refresh by the provider timeout, and runs the token HTTP request through the
// provider's guard (concurrency + circuit breaker), tracing, and transport.
type oauthTokenSource struct {
	auth       Auth
	timeout    time.Duration
	httpClient *http.Client
	style      atomic.Int32 // 0 unknown, 1 AuthStyleInParams, 2 AuthStyleInHeader

	mu       sync.Mutex
	cached   *oauth2.Token
	inflight *oauthCall
}

func newOAuthTokenSource(a Auth, timeout time.Duration, rt http.RoundTripper) *oauthTokenSource {
	return &oauthTokenSource{
		auth:    a,
		timeout: timeout,
		httpClient: &http.Client{
			Transport:     rt,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (s *oauthTokenSource) token(reqCtx context.Context) (*oauth2.Token, error) {
	if err := reqCtx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.cached != nil && s.cached.Valid() {
		tok := s.cached
		s.mu.Unlock()
		return tok, nil
	}
	call := s.inflight
	if call == nil {
		fetchCtx, cancel := context.WithCancelCause(context.WithoutCancel(reqCtx))
		call = &oauthCall{done: make(chan struct{}), cancel: cancel}
		s.inflight = call
		go s.fetch(fetchCtx, call)
	}
	call.waiters++
	s.mu.Unlock()

	select {
	case <-call.done:
		return call.tok, call.err
	case <-reqCtx.Done():
		err := reqCtx.Err()
		s.mu.Lock()
		if !errors.Is(err, context.Canceled) {
			call.timedOut = true
		}
		call.waiters--
		shouldCancel := call.waiters == 0 && s.inflight == call
		timedOut := call.timedOut
		if shouldCancel {
			s.inflight = nil
		}
		s.mu.Unlock()
		if shouldCancel {
			cause := context.Canceled
			if timedOut {
				cause = context.DeadlineExceeded
			}
			call.cancel(cause)
			<-call.done
		}
		return nil, err
	}
}

func (s *oauthTokenSource) fetch(baseCtx context.Context, call *oauthCall) {
	defer call.cancel(nil)
	ctx, cancel := context.WithTimeout(baseCtx, s.timeout)
	defer cancel()
	ctx = context.WithValue(ctx, oauth2.HTTPClient, s.httpClient)

	tok, err := s.retrieve(ctx)

	s.mu.Lock()
	if tok != nil && err == nil {
		s.cached = tok
	}
	if s.inflight == call {
		s.inflight = nil
	}
	call.tok, call.err = tok, err
	close(call.done)
	s.mu.Unlock()
}

func (s *oauthTokenSource) retrieve(ctx context.Context) (*oauth2.Token, error) {
	known := oauth2.AuthStyle(s.style.Load())
	tryStyle := known
	if tryStyle == oauth2.AuthStyleAutoDetect {
		tryStyle = oauth2.AuthStyleInHeader
	}
	cfg := clientcredentials.Config{
		ClientID:     s.auth.ClientID,
		ClientSecret: s.auth.ClientSecret,
		TokenURL:     s.auth.TokenURL,
		Scopes:       s.auth.Scopes,
		AuthStyle:    tryStyle,
	}
	tok, err := cfg.Token(ctx)
	if err == nil {
		if known == oauth2.AuthStyleAutoDetect {
			s.style.Store(int32(tryStyle))
		}
		return tok, nil
	}
	// Only probe AuthStyleInParams when the server explicitly rejected Basic
	// header credentials with 400 or 401; never double-send on timeouts, 5xx,
	// circuit-open, or private-host refusals.
	var re *oauth2.RetrieveError
	if known == oauth2.AuthStyleAutoDetect && errors.As(err, &re) && re.Response != nil &&
		(re.Response.StatusCode == http.StatusBadRequest || re.Response.StatusCode == http.StatusUnauthorized) {
		cfg.AuthStyle = oauth2.AuthStyleInParams
		if tok2, err2 := cfg.Token(ctx); err2 == nil {
			s.style.Store(int32(oauth2.AuthStyleInParams))
			return tok2, nil
		}
	}
	return nil, err
}

func (t *authTransport) signHMAC(req *http.Request, body []byte) {
	a := t.auth
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	payload := a.Payload
	if payload == "" {
		payload = defaultHMACPayload
	}
	payload = strings.NewReplacer(
		`\n`, "\n",
		"{method}", req.Method,
		"{path}", req.URL.Path,
		"{query}", req.URL.RawQuery,
		"{timestamp}", ts,
		"{body}", string(body),
	).Replace(payload)
	mac := hmac.New(sha256.New, []byte(a.Secret))
	mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))
	if a.Encoding == "base64" {
		sig = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}
	header := a.Header
	if header == "" {
		header = "X-Signature"
	}
	req.Header.Set(header, sig)
	tsHeader := a.TimestampHeader
	if tsHeader == "" && strings.Contains(payloadTemplate(a), "{timestamp}") {
		tsHeader = "X-Timestamp"
	}
	if tsHeader != "" {
		req.Header.Set(tsHeader, ts)
	}
}

func payloadTemplate(a Auth) string {
	if a.Payload == "" {
		return defaultHMACPayload
	}
	return a.Payload
}

// readBody returns the request body and leaves dst able to send (and resend) it.
func readBody(src, dst *http.Request) ([]byte, error) {
	if src.Body == nil || src.Body == http.NoBody {
		return nil, nil
	}
	b, err := io.ReadAll(src.Body)
	src.Body.Close()
	src.Body = http.NoBody
	if err != nil {
		return nil, fmt.Errorf("httpx: read request body for signing: %w", err)
	}
	dst.Body = io.NopCloser(bytes.NewReader(b))
	dst.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }
	dst.ContentLength = int64(len(b))
	return b, nil
}

// UseSigner installs the vendor-specific Signer of a provider whose
// auth.type is custom. Call it in app.Setup; a call before it fails with
// ErrNoSigner. Panics if auth.type is not "custom" or s is nil.
func (c *Client) UseSigner(s Signer) *Client {
	if c.auth.auth.Type != "custom" {
		panic(fmt.Sprintf("httpx: providers.%s: UseSigner requires auth.type \"custom\" (got %q)", c.Name, c.auth.auth.Type))
	}
	if isNilSigner(s) {
		panic(fmt.Sprintf("httpx: providers.%s: UseSigner requires a non-nil Signer", c.Name))
	}
	c.auth.signer.Store(&s)
	return c
}

func isNilSigner(s Signer) bool {
	if s == nil {
		return true
	}
	v := reflect.ValueOf(s)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

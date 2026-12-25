// Package centrifugox is the push server (Centrifugo) for a service, opened
// by the framework from the `centrifugo:` section: Publish sends a message
// to a channel through Centrifugo's HTTP API (a span of the request's trace),
// ConnectionToken signs the JWT a client connects with. kitexx opens it and
// hands it over as Runtime.Centrifugo.
package centrifugox

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/zlog"
)

// Config is the `centrifugo:` section of a service configuration.
type Config struct {
	Enabled bool   `yaml:"enabled"`
	Source  string `yaml:"source"` // static (default) or platform (infra.yaml in Nacos)

	// APIAddr "http://host:9000", APIKey (the HTTP API key) and TokenSecret
	// (the HMAC secret client tokens are signed with): the server, with
	// source static.
	APIAddr     string `yaml:"api_addr"`
	APIKey      string `yaml:"api_key"`
	TokenSecret string `yaml:"token_secret"`
	// TokenTTL is how long a connection token is valid. Default 24h.
	TokenTTL config.Duration `yaml:"token_ttl"`
	// UserChannel is the prefix of a user's own channel: UserChannel(uid)
	// is where the service publishes to one user and the channel a
	// connection token subscribes its holder to (server side, so the
	// client needs no permission and cannot pick another user's channel).
	// Default "user:" (the Centrifugo namespace "user").
	UserChannel string `yaml:"user_channel"`
}

const (
	SourceStatic   = "static"
	SourcePlatform = "platform"

	defaultUserChannel = "user:"
	defaultTokenTTL    = 24 * time.Hour
	maxResponseBytes   = 4 << 20
	tracerName         = "github.com/devkit-infra/devkit-common/centrifugox"
)

func (c Config) SourceName() string {
	if s := strings.TrimSpace(c.Source); s != "" {
		return s
	}
	return SourceStatic
}

// Validate rejects a configuration that cannot work, naming the setting.
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.TokenTTL < 0 {
		return fmt.Errorf("centrifugox: centrifugo.token_ttl %s: must not be negative", time.Duration(c.TokenTTL))
	}
	switch c.SourceName() {
	case SourceStatic:
		if strings.TrimSpace(c.APIAddr) == "" {
			return fmt.Errorf("centrifugox: centrifugo.api_addr is required with source static")
		}
	case SourcePlatform:
	default:
		return fmt.Errorf("centrifugox: centrifugo.source is %q; it must be %s or %s", c.Source, SourceStatic, SourcePlatform)
	}
	return nil
}

// Target is a server to talk to, once resolved.
type Target struct {
	APIAddr     string
	APIKey      string
	TokenSecret string
}

// Static is the target of a static configuration.
func (c Config) Static() Target {
	return Target{APIAddr: strings.TrimRight(strings.TrimSpace(c.APIAddr), "/"), APIKey: c.APIKey, TokenSecret: c.TokenSecret}
}

// Client talks to one Centrifugo.
type Client struct {
	api         string
	key         string
	secret      []byte
	ttl         time.Duration
	userChannel string
	http        *http.Client
}

// Open checks the server answers (the info call) and returns the client.
// A service holds only the key it needs: the API key to publish (and read
// history), the token secret to sign connection tokens. With the token
// secret alone it never calls the server, and Open does not either.
func Open(ctx context.Context, t Target, cfg Config) (*Client, error) {
	if t.APIAddr == "" || (t.APIKey == "" && t.TokenSecret == "") {
		return nil, fmt.Errorf("centrifugox: api_addr and an api_key or a token_secret are required")
	}
	c := &Client{
		api:         strings.TrimRight(t.APIAddr, "/"),
		key:         t.APIKey,
		secret:      []byte(t.TokenSecret),
		ttl:         cfg.TokenTTL.Or(defaultTokenTTL),
		userChannel: cmp.Or(cfg.UserChannel, defaultUserChannel),
		http: &http.Client{
			Transport: newTransport(),
			Timeout:   10 * time.Second,
		},
	}
	if c.key == "" {
		return c, nil // signs tokens only
	}
	var info json.RawMessage
	if err := c.call(ctx, "info", map[string]any{}, &info); err != nil {
		return nil, fmt.Errorf("centrifugox: %s: %w (is Centrifugo up, is the API key right?)", t.APIAddr, err)
	}
	return c, nil
}

// Publish sends data (JSON) to a channel: what a subscriber of that channel
// receives. Channels are "<namespace>:<name>", e.g. "user:42".
func (c *Client) Publish(ctx context.Context, channel string, data any) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "centrifugo.publish",
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("messaging.destination.name", channel)))
	defer span.End()
	var result json.RawMessage
	if err := c.call(ctx, "publish", map[string]any{"channel": channel, "data": data}, &result); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		zlog.Ctx(ctx).Error("push not published", zlog.Str("channel", channel), zlog.Err(err))
		return err
	}
	zlog.Ctx(ctx).Info("push published", zlog.Str("channel", channel))
	return nil
}

// History returns the last messages of a channel (the namespace must keep
// history); handy for tests and for a client that reconnects.
func (c *Client) History(ctx context.Context, channel string, limit int) ([]json.RawMessage, error) {
	var result struct {
		Publications []struct {
			Data json.RawMessage `json:"data"`
		} `json:"publications"`
	}
	if err := c.call(ctx, "history", map[string]any{"channel": channel, "limit": limit}, &result); err != nil {
		return nil, err
	}
	out := make([]json.RawMessage, 0, len(result.Publications))
	for _, p := range result.Publications {
		out = append(out, p.Data)
	}
	return out, nil
}

// ConnectionToken signs the JWT a client presents when it connects: its
// subject is the user id, so Centrifugo knows who it is and the service can
// publish to "user:<id>". The gateway hands it to a logged-in client. The
// token always subscribes its holder to the user's own channel
// (UserChannel), then to extraChannels: the member gateway's method.
//
// 签会员的连接令牌：subject 是 uid，频道永远先带 `user:<uid>`，再加 extraChannels。
func (c *Client) ConnectionToken(userID string, extraChannels ...string) (string, error) {
	return c.ConnectionTokenChannels(userID, append([]string{c.UserChannel(userID)}, extraChannels...)...)
}

// ConnectionTokenChannels signs a connection JWT for subject that subscribes
// its holder to exactly channels, nothing added: no "user:<subject>" unless
// the caller lists it. For a connection that is not a member, for instance an
// agent, whose numeric id may collide with a member's; such a connection
// must not receive the member's "user:" channel. Centrifugo also treats the
// subject as the user everywhere (presence, disconnecting a user, per-user
// connection limits), so give a non-member a subject that cannot be a
// member's, such as "agent:42", rather than the bare id.
//
// 按明确的频道列表签连接令牌，不自动加 `user:`：给代理这类不是会员的连接用（代理与会员的数字 uid 可能重叠，
// 不能让代理订到会员的 `user:` 频道）。Centrifugo 把 subject 当用户身份用在各处（在线状态、按用户踢连接、
// 每用户连接数），非会员的 subject 建议用 `agent:42` 这类不会和会员撞上的值，不要裸 uid。
func (c *Client) ConnectionTokenChannels(subject string, channels ...string) (string, error) {
	if len(c.secret) == 0 {
		return "", fmt.Errorf("centrifugox: token_secret is not set; connection tokens cannot be signed")
	}
	if strings.TrimSpace(subject) == "" {
		return "", fmt.Errorf("centrifugox: a connection token needs a subject")
	}
	now := time.Now()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, connectionClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   subject,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(c.ttl)),
		},
		Channels: append([]string(nil), channels...),
	})
	return tok.SignedString(c.secret)
}

// connectionClaims: Centrifugo's "channels" claim lists the server-side
// subscriptions the connection gets at connect; the client receives them
// on its connection ("publication" with the channel), without subscribing.
type connectionClaims struct {
	jwt.RegisteredClaims
	Channels []string `json:"channels,omitempty"`
}

// UserChannel is the channel of one user: Publish to it to reach that
// user; the user's connection token subscribes to it.
func (c *Client) UserChannel(userID string) string {
	return c.userChannel + userID
}

func newTransport() *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// APIError is Centrifugo's API error object, returned when an HTTP API call
// answers with a non-zero error code so callers can inspect Code with
// errors.As.
type APIError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *APIError) Error() string { return fmt.Sprintf("centrifugo error %d: %s", e.Code, e.Message) }

// call POSTs one API method and decodes its result.
func (c *Client) call(ctx context.Context, method string, params any, result any) error {
	if c.key == "" {
		return fmt.Errorf("centrifugox: %s needs the API key; this service only has the token secret (it signs connection tokens)", method)
	}
	body, err := json.Marshal(params)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.api+"/api/"+method, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.key)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("centrifugo %s: read response: %w", method, err)
	}
	if int64(len(raw)) > maxResponseBytes {
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("centrifugo %s: HTTP %d: %s", method, resp.StatusCode, clip(strings.TrimSpace(string(raw[:512])), 512))
		}
		return fmt.Errorf("centrifugo %s: response body exceeds %d bytes", method, maxResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("centrifugo %s: HTTP %d: %s", method, resp.StatusCode, clip(strings.TrimSpace(string(raw)), 512))
	}
	var envelope struct {
		Error  *APIError       `json:"error"`
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("centrifugo %s: %w: %s", method, err, clip(strings.TrimSpace(string(raw)), 512))
	}
	if envelope.Error != nil && envelope.Error.Code != 0 {
		return envelope.Error
	}
	if result != nil && len(envelope.Result) > 0 {
		return json.Unmarshal(envelope.Result, result)
	}
	return nil
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

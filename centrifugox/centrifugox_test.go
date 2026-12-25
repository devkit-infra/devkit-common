package centrifugox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

// fakeCentrifugo answers the three API methods the client uses.
func fakeCentrifugo(t *testing.T) (*httptest.Server, *[]map[string]any) {
	t.Helper()
	var published []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "key" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var params map[string]any
		_ = json.NewDecoder(r.Body).Decode(&params)
		switch strings.TrimPrefix(r.URL.Path, "/api/") {
		case "info":
			w.Write([]byte(`{"result":{"nodes":[{"name":"fake"}]}}`))
		case "publish":
			if params["channel"] == "forbidden:x" {
				w.Write([]byte(`{"error":{"code":103,"message":"permission denied"}}`))
				return
			}
			published = append(published, params)
			w.Write([]byte(`{"result":{}}`))
		case "history":
			pubs := []map[string]any{}
			for _, p := range published {
				if p["channel"] == params["channel"] {
					pubs = append(pubs, map[string]any{"data": p["data"]})
				}
			}
			json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"publications": pubs}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &published
}

func TestPublishHistoryAndErrors(t *testing.T) {
	zlogtest.Discard(t)
	srv, published := fakeCentrifugo(t)
	c, err := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key", TokenSecret: "s"}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(context.Background(), "user:42", map[string]any{"type": "member.updated", "uid": 42}); err != nil {
		t.Fatal(err)
	}
	if len(*published) != 1 || (*published)[0]["channel"] != "user:42" {
		t.Errorf("published: %v", *published)
	}
	hist, err := c.History(context.Background(), "user:42", 10)
	if err != nil || len(hist) != 1 || !strings.Contains(string(hist[0]), "member.updated") {
		t.Errorf("history: %v %v", hist, err)
	}
	err = c.Publish(context.Background(), "forbidden:x", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != 103 || apiErr.Message != "permission denied" {
		t.Errorf("an APIError must be inspectable via errors.As: %v", err)
	}
	if _, err := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "wrong"}, Config{}); err == nil || !strings.Contains(err.Error(), "API key") {
		t.Errorf("a wrong key fails Open with the hint: %v", err)
	}
}

func TestConnectionToken(t *testing.T) {
	zlogtest.Discard(t)
	srv, _ := fakeCentrifugo(t)
	c, err := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key", TokenSecret: "secret"}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	tok, err := c.ConnectionToken("42")
	if err != nil {
		t.Fatal(err)
	}
	claims := connectionClaims{}
	parsed, err := jwt.ParseWithClaims(tok, &claims, func(*jwt.Token) (any, error) { return []byte("secret"), nil })
	if err != nil || !parsed.Valid || claims.Subject != "42" || claims.ExpiresAt == nil {
		t.Errorf("token: %v %+v", err, claims)
	}
	if len(claims.Channels) != 1 || claims.Channels[0] != "user:42" || c.UserChannel("42") != "user:42" {
		t.Errorf("channels: %v", claims.Channels)
	}
	tok2, _ := c.ConnectionToken("42", "odds:live")
	claims = connectionClaims{}
	if _, err := jwt.ParseWithClaims(tok2, &claims, func(*jwt.Token) (any, error) { return []byte("secret"), nil }); err != nil || len(claims.Channels) != 2 {
		t.Errorf("extra channels: %v %v", err, claims.Channels)
	}
	none, _ := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key"}, Config{})
	if _, err := none.ConnectionToken("42"); err == nil {
		t.Error("without a secret no token")
	}
}

// ConnectionTokenChannels: exactly the channels given, no user: channel added;
// the member method still forces user:<uid> first. An agent whose id collides
// with a member's therefore never receives the member's channel.
func TestConnectionTokenChannels(t *testing.T) {
	zlogtest.Discard(t)
	srv, _ := fakeCentrifugo(t)
	c, err := Open(context.Background(), Target{APIAddr: srv.URL, TokenSecret: "secret"}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	parse := func(tok string) connectionClaims {
		claims := connectionClaims{}
		parsed, err := jwt.ParseWithClaims(tok, &claims, func(*jwt.Token) (any, error) { return []byte("secret"), nil })
		if err != nil || !parsed.Valid {
			t.Fatalf("token: %v", err)
		}
		return claims
	}
	must := func(tok string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	tok, err := c.ConnectionTokenChannels("agent:42", "agent:42", "agent_content:sp")
	if err != nil {
		t.Fatal(err)
	}
	claims := parse(tok)
	if claims.Subject != "agent:42" || claims.ExpiresAt == nil {
		t.Errorf("subject / expiry: %+v", claims)
	}
	if got := strings.Join(claims.Channels, ","); got != "agent:42,agent_content:sp" {
		t.Errorf("channels must be exactly the list given, no user: added: %q", got)
	}
	for _, ch := range claims.Channels {
		if strings.HasPrefix(ch, "user:") {
			t.Errorf("a user: channel crept in: %v", claims.Channels)
		}
	}
	// No channels at all is allowed (the client subscribes itself where the namespace lets it).
	if claims := parse(must(c.ConnectionTokenChannels("42"))); len(claims.Channels) != 0 {
		t.Errorf("no channels asked, got %v", claims.Channels)
	}
	// user: only when the caller lists it.
	if claims := parse(must(c.ConnectionTokenChannels("42", "user:42"))); strings.Join(claims.Channels, ",") != "user:42" {
		t.Errorf("explicit user: channel kept as given: %v", claims.Channels)
	}
	// The member method keeps its contract: user:<uid> first, extras after.
	if claims := parse(must(c.ConnectionToken("42", "odds:live", "content:sp"))); strings.Join(claims.Channels, ",") != "user:42,odds:live,content:sp" {
		t.Errorf("ConnectionToken: %v", claims.Channels)
	}
	if _, err := c.ConnectionTokenChannels("", "agent:1"); err == nil {
		t.Error("an empty subject is refused")
	}
	none, _ := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key"}, Config{})
	if _, err := none.ConnectionTokenChannels("agent:42", "agent:42"); err == nil {
		t.Error("without a secret no token")
	}
}

// One key each: the signer (token secret only) never calls the server and
// cannot publish; the publisher (API key only) cannot sign; neither is no client.
func TestSplitKeys(t *testing.T) {
	zlogtest.Discard(t)
	srv, calls := fakeCentrifugo(t)
	signer, err := Open(context.Background(), Target{APIAddr: srv.URL, TokenSecret: "secret"}, Config{})
	if err != nil || len(*calls) != 0 {
		t.Fatalf("signer: %v, %d calls", err, len(*calls))
	}
	if _, err := signer.ConnectionToken("42"); err != nil {
		t.Fatal(err)
	}
	if err := signer.Publish(context.Background(), "user:42", map[string]any{"a": 1}); err == nil || len(*calls) != 0 {
		t.Fatalf("the signer published: %v", err)
	}
	pub, err := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key"}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pub.ConnectionToken("42"); err == nil {
		t.Fatal("the publisher signed a token")
	}
	if _, err := Open(context.Background(), Target{APIAddr: srv.URL}, Config{}); err == nil {
		t.Fatal("no key accepted")
	}
}

func TestTransportPoolAndBodyReadGuards(t *testing.T) {
	zlogtest.Discard(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/api/") {
		case "info":
			w.Write([]byte(`{"result":{}}`))
		case "publish":
			var p map[string]any
			_ = json.NewDecoder(r.Body).Decode(&p)
			switch p["channel"] {
			case "cut":
				w.Header().Set("Content-Length", "1024")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"result":`))
				if hj, ok := w.(http.Hijacker); ok {
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
					}
				}
			case "oversize":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"result":{"pad":"`))
				chunk := bytes.Repeat([]byte("a"), 64<<10)
				for written := 0; written <= maxResponseBytes; written += len(chunk) {
					if _, err := w.Write(chunk); err != nil {
						return
					}
				}
			}
		}
	}))
	defer srv.Close()

	c1, err := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key"}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := Open(context.Background(), Target{APIAddr: srv.URL, APIKey: "key"}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	tr1, ok1 := c1.http.Transport.(*http.Transport)
	tr2, ok2 := c2.http.Transport.(*http.Transport)
	if !ok1 || !ok2 || tr1 == http.DefaultTransport || tr1 == tr2 || tr1.MaxIdleConnsPerHost != 32 {
		t.Fatalf("expected dedicated pooled transport with MaxIdleConnsPerHost=32, got tr1=%+v same=%v", tr1, tr1 == tr2)
	}

	if err := c1.Publish(context.Background(), "cut", map[string]any{}); err == nil || !strings.Contains(err.Error(), "read response") {
		t.Errorf("truncated body read error should be surfaced, got %v", err)
	}
	if err := c1.Publish(context.Background(), "oversize", map[string]any{}); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Errorf("oversized body should be rejected, got %v", err)
	}
}

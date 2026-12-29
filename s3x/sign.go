package s3x

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	SignPath  = "path"
	SignQuery = "query"

	signedPathMarker = "_signed"
)

// ErrInvalidSignature: the signed URL is malformed, altered, expired or
// outside the service's prefix.
var ErrInvalidSignature = errors.New("s3x: invalid or expired signature")

// ErrDirectoryRequired: a path line was asked for an object that lies in a
// directory, and the request names none (WithDirectory). It is the caller's
// omission, not a property of the object, so CDN.SignAll returns it instead of
// moving on to the next line.
var ErrDirectoryRequired = errors.New("s3x: path signing requires an explicit directory (pass WithDirectory); use query signing for single-object URLs")

// SignRequest describes a CDN URL to sign. Keys and directories are full
// object paths including the service prefix; Client.SignWith and
// Client.SignedURL add the prefix themselves.
type SignRequest struct {
	Key string
	TTL time.Duration
	// Directory is the directory a path signature authorizes. Path signing
	// requires an explicit Directory (e.g. via WithDirectory); query signing
	// authorizes Key only.
	Directory string
	// Region selects among CDN lines; individual signers ignore it.
	Region string
}

// LineSigner issues temporary CDN URLs. Implement it to support a CDN
// provider's own signing scheme.
type LineSigner interface {
	Sign(req SignRequest) (string, error)
}

// ObjectOnlySigner is optionally implemented by a LineSigner that authorizes
// one object and does not accept SignRequest.Directory. CDN clears Directory
// for such a line.
type ObjectOnlySigner interface {
	SignsObjectOnly() bool
}

// SignsObjectOnly reports whether this signer authorizes one object through
// query parameters.
func (s *HMACSigner) SignsObjectOnly() bool { return s.mode == SignQuery }

// LineVerifier is implemented by signers that can also verify their URLs.
// Verify returns the full object key without the signature.
type LineVerifier interface {
	Verify(signedURL string) (string, error)
}

// HMACConfig configures generic HMAC-SHA256 URL signing.
type HMACConfig struct {
	// BaseURL is the CDN address, optionally with a path, such as
	// https://cdn.example.com or https://cdn.example.com/media.
	BaseURL string
	// Secret is shared with the CDN edge or origin that verifies URLs; at
	// least 16 bytes. The signature does not cover the CDN host or base path:
	// lines that serve different content must use different secrets. Only
	// primary and backup lines serving the same content may share one.
	Secret string
	// Prefix restricts signing and verification to this service prefix.
	Prefix string
	// AllowedPathQuery lists query parameter names that verification of a
	// path signature accepts. Default empty: any query parameter is refused.
	// These parameters are not covered by the signature; list only harmless
	// ones, never parameters that change the response such as
	// response-content-type. Query signatures always refuse extra parameters.
	AllowedPathQuery []string
}

// HMACSigner signs and verifies CDN URLs. It is safe for concurrent use.
type HMACSigner struct {
	mode         string
	scheme       string
	host         string
	base         string
	basePath     []string
	secret       string
	prefix       string
	now          func() time.Time
	allowedQuery map[string]bool
}

// NewPathSigner returns a signer whose URLs have the form
//
//	<base>/_signed/<expires>.<depth>.<hmac>/<service>/<directory>/<file>
//
// The signature covers the directory, so relative HLS child playlists and
// segments inherit it.
func NewPathSigner(cfg HMACConfig) (*HMACSigner, error) {
	return newHMACSigner(SignPath, cfg)
}

// NewQuerySigner returns a signer whose URLs authorize one object through
// the expires and signature query parameters.
func NewQuerySigner(cfg HMACConfig) (*HMACSigner, error) {
	return newHMACSigner(SignQuery, cfg)
}

func newHMACSigner(mode string, cfg HMACConfig) (*HMACSigner, error) {
	if len(cfg.Secret) < 16 {
		return nil, fmt.Errorf("s3x: CDN signing secret must be at least 16 bytes")
	}
	u, err := url.Parse(strings.TrimRight(cfg.BaseURL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return nil, fmt.Errorf("s3x: invalid CDN base URL")
	}
	var basePath []string
	if p := strings.Trim(u.EscapedPath(), "/"); p != "" {
		basePath, err = splitEscaped(p)
		if err != nil {
			return nil, fmt.Errorf("s3x: invalid CDN base URL path")
		}
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix != "" {
		if err := checkSignedPath(prefix); err != nil {
			return nil, err
		}
	}
	allowed := make(map[string]bool, len(cfg.AllowedPathQuery))
	for _, name := range cfg.AllowedPathQuery {
		if name == "" {
			return nil, fmt.Errorf("s3x: allowed path query parameter name is empty")
		}
		allowed[name] = true
	}
	return &HMACSigner{mode: mode, scheme: u.Scheme, host: u.Host,
		base: u.Scheme + "://" + u.Host + joinBase(basePath), basePath: basePath,
		secret: cfg.Secret, prefix: prefix, now: time.Now, allowedQuery: allowed}, nil
}

func joinBase(p []string) string {
	if len(p) == 0 {
		return ""
	}
	return "/" + escapeSegments(p)
}

func escapeSegments(p []string) string {
	out := make([]string, len(p))
	for i, s := range p {
		out[i] = url.PathEscape(s)
	}
	return strings.Join(out, "/")
}

func checkSegment(s string) error {
	if s == "" || s == "." || s == ".." || !utf8.ValidString(s) || strings.ContainsAny(s, "/\\") {
		return ErrInvalidSignature
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return ErrInvalidSignature
		}
	}
	return nil
}

func checkSignedPath(p string) error {
	for _, s := range strings.Split(p, "/") {
		if err := checkSegment(s); err != nil {
			return fmt.Errorf("s3x: invalid path %q for CDN signing", p)
		}
	}
	return nil
}

func splitEscaped(p string) ([]string, error) {
	parts := strings.Split(p, "/")
	for i, s := range parts {
		d, err := url.PathUnescape(s)
		if err != nil {
			return nil, ErrInvalidSignature
		}
		if err := checkSegment(d); err != nil {
			return nil, err
		}
		parts[i] = d
	}
	return parts, nil
}

func (s *HMACSigner) inPrefix(p string) bool {
	return s.prefix == "" || strings.HasPrefix(p, s.prefix+"/")
}

// validScope refuses a path signature over the whole service prefix.
func (s *HMACSigner) validScope(dir string) bool {
	if dir == "" {
		return false
	}
	if s.prefix != "" {
		return strings.HasPrefix(dir, s.prefix+"/")
	}
	return true
}

func (s *HMACSigner) mac(mode, scope, expires string) []byte {
	h := hmac.New(sha256.New, []byte(s.secret))
	for _, f := range []string{"devkit-s3x-v1", mode, s.prefix, scope, expires} {
		fmt.Fprintf(h, "%d:%s", len(f), f)
	}
	return h.Sum(nil)
}

// Sign implements LineSigner.
func (s *HMACSigner) Sign(req SignRequest) (string, error) {
	if req.TTL <= 0 {
		return "", fmt.Errorf("s3x: signing ttl must be positive")
	}
	if err := checkSignedPath(req.Key); err != nil {
		return "", err
	}
	if !s.inPrefix(req.Key) {
		return "", fmt.Errorf("s3x: key %q is outside prefix %q", req.Key, s.prefix)
	}
	exp := s.now().Add(req.TTL)
	unix := exp.Unix()
	if exp.Nanosecond() != 0 {
		unix++
	}
	expires := strconv.FormatInt(unix, 10)
	escaped := escapeSegments(strings.Split(req.Key, "/"))
	if s.mode == SignQuery {
		if req.Directory != "" {
			return "", fmt.Errorf("s3x: query signing authorizes one object, not a directory")
		}
		q := url.Values{}
		q.Set("expires", expires)
		q.Set("signature", hex.EncodeToString(s.mac(SignQuery, req.Key, expires)))
		return s.base + "/" + escaped + "?" + q.Encode(), nil
	}
	dir := req.Directory
	if dir == "" {
		rel := req.Key
		if s.prefix != "" {
			rel = strings.TrimPrefix(rel, s.prefix+"/")
		}
		if !strings.Contains(rel, "/") {
			return "", fmt.Errorf("s3x: path signing cannot authorize %q, an object at the root of the service; use query signing for it", req.Key)
		}
		return "", ErrDirectoryRequired
	}
	if err := checkSignedPath(dir); err != nil || !s.validScope(dir) {
		return "", fmt.Errorf("s3x: path signing needs an explicit subdirectory of the service; use query signing for single-object URLs")
	}
	if !strings.HasPrefix(req.Key, dir+"/") {
		return "", fmt.Errorf("s3x: key %q is not inside directory %q", req.Key, dir)
	}
	depth := strings.Count(dir, "/") + 1
	token := expires + "." + strconv.Itoa(depth) + "." + hex.EncodeToString(s.mac(SignPath, dir, expires))
	return s.base + "/" + signedPathMarker + "/" + token + "/" + escaped, nil
}

// Verify checks a signed URL, or the request URI an origin receives, and
// returns the full object key without the signature. Path signatures refuse
// query parameters unless HMACConfig.AllowedPathQuery lists them.
func (s *HMACSigner) Verify(signedURL string) (string, error) {
	u, err := url.Parse(signedURL)
	if err != nil {
		return "", ErrInvalidSignature
	}
	if u.User != nil || u.Opaque != "" || u.Fragment != "" {
		return "", ErrInvalidSignature
	}
	if u.IsAbs() || u.Host != "" {
		if u.Scheme != s.scheme || !strings.EqualFold(u.Host, s.host) {
			return "", ErrInvalidSignature
		}
	}
	escaped := u.EscapedPath()
	if !strings.HasPrefix(escaped, "/") {
		return "", ErrInvalidSignature
	}
	parts, err := splitEscaped(escaped[1:])
	if err != nil || len(parts) < len(s.basePath) {
		return "", ErrInvalidSignature
	}
	for i, b := range s.basePath {
		if parts[i] != b {
			return "", ErrInvalidSignature
		}
	}
	parts = parts[len(s.basePath):]

	var expires, signature, scope, key string
	switch s.mode {
	case SignPath:
		if len(parts) < 3 || parts[0] != signedPathMarker {
			return "", ErrInvalidSignature
		}
		if u.RawQuery != "" || u.ForceQuery {
			if len(s.allowedQuery) == 0 || u.RawQuery == "" {
				return "", ErrInvalidSignature
			}
			q, err := url.ParseQuery(u.RawQuery)
			if err != nil || len(q) == 0 {
				return "", ErrInvalidSignature
			}
			for name, values := range q {
				if !s.allowedQuery[name] || len(values) != 1 {
					return "", ErrInvalidSignature
				}
			}
		}
		token := strings.Split(parts[1], ".")
		if len(token) != 3 {
			return "", ErrInvalidSignature
		}
		expires, signature = token[0], token[2]
		depth, err := strconv.Atoi(token[1])
		object := parts[2:]
		if err != nil || depth < 1 || depth >= len(object) || strconv.Itoa(depth) != token[1] {
			return "", ErrInvalidSignature
		}
		scope = strings.Join(object[:depth], "/")
		key = strings.Join(object, "/")
		if !s.validScope(scope) {
			return "", ErrInvalidSignature
		}
	case SignQuery:
		if len(parts) == 0 {
			return "", ErrInvalidSignature
		}
		q, err := url.ParseQuery(u.RawQuery)
		if err != nil || len(q) != 2 || len(q["expires"]) != 1 || len(q["signature"]) != 1 {
			return "", ErrInvalidSignature
		}
		expires, signature = q.Get("expires"), q.Get("signature")
		key = strings.Join(parts, "/")
		scope = key
	default:
		return "", ErrInvalidSignature
	}
	if !s.inPrefix(key) {
		return "", ErrInvalidSignature
	}
	got, err := hex.DecodeString(signature)
	if err != nil || !hmac.Equal(got, s.mac(s.mode, scope, expires)) {
		return "", ErrInvalidSignature
	}
	unix, err := strconv.ParseInt(expires, 10, 64)
	if err != nil || strconv.FormatInt(unix, 10) != expires {
		return "", ErrInvalidSignature
	}
	if s.now().Unix() >= unix {
		return "", ErrInvalidSignature
	}
	return key, nil
}

// VerifyPathSignature verifies a path-prefix signed URL and returns the full
// object key. An origin or edge can call it with the incoming request URI.
func VerifyPathSignature(cfg HMACConfig, signedURL string) (string, error) {
	s, err := NewPathSigner(cfg)
	if err != nil {
		return "", err
	}
	return s.Verify(signedURL)
}

// VerifyQuerySignature verifies a query signed URL and returns the full
// object key.
func VerifyQuerySignature(cfg HMACConfig, signedURL string) (string, error) {
	s, err := NewQuerySigner(cfg)
	if err != nil {
		return "", err
	}
	return s.Verify(signedURL)
}

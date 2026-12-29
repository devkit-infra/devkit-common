package s3x

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"time"
)

// CDNConfig is s3.cdn: signed delivery lines in front of the buckets.
type CDNConfig struct {
	// ForceBackup promotes backup lines ahead of primary lines while keeping
	// primary lines as trailing fallbacks.
	ForceBackup bool            `yaml:"force_backup"`
	Lines       []CDNLineConfig `yaml:"lines"`
	// Factories supplies custom LineSigner builders keyed by CDNLineConfig.Mode
	// (such as "bunny") for Config.Validate and Open without global state.
	Factories map[string]SignerFactory `yaml:"-"`
}

// SignerFactory builds a custom LineSigner for a CDNLineConfig.Mode value.
type SignerFactory func(line CDNLineConfig, prefix string) (LineSigner, error)

// CDNLineConfig is one configured CDN line.
type CDNLineConfig struct {
	Name    string `yaml:"name"`
	BaseURL string `yaml:"base_url"`
	// Mode: "path" (default) or "query".
	Mode string `yaml:"mode"`
	// Secret, or SecretEnv naming the environment variable that holds it.
	// Lines serving different content must use different secrets.
	Secret    string `yaml:"secret"`
	SecretEnv string `yaml:"secret_env"`
	// Weight is the relative share of traffic. Unset: 1. 0 disables the line.
	Weight *int `yaml:"weight"`
	// Regions this line serves. Empty: every region.
	Regions []string `yaml:"regions"`
	// Backup lines are used when no primary line is available, and are
	// returned as alternatives for client-side failover.
	Backup bool `yaml:"backup"`
	// Public: the line is in front of the public bucket. Default: private.
	Public bool `yaml:"public"`
}

// Line is a CDN line with any LineSigner.
type Line struct {
	Name    string
	Signer  LineSigner
	Weight  *int
	Regions []string
	Backup  bool
}

// SignedURL is a temporary URL and the CDN line that serves it.
type SignedURL struct {
	URL  string `json:"url"`
	Line string `json:"line"`
}

// CDN selects lines by region and weight. It is safe for concurrent use.
type CDN struct {
	forceBackup bool
	lines       []Line
}

// ForceBackup reports whether backup lines are prioritized ahead of primary lines.
func (c *CDN) ForceBackup() bool { return c != nil && c.forceBackup }

func (l CDNLineConfig) signer(prefix string) (*HMACSigner, error) {
	secret := l.Secret
	if l.SecretEnv != "" {
		if secret != "" {
			return nil, fmt.Errorf("set either secret or secret_env")
		}
		secret = os.Getenv(l.SecretEnv)
		if secret == "" {
			return nil, fmt.Errorf("environment variable %s is not set", l.SecretEnv)
		}
	}
	cfg := HMACConfig{BaseURL: l.BaseURL, Secret: secret, Prefix: prefix}
	switch l.Mode {
	case "", SignPath:
		return NewPathSigner(cfg)
	case SignQuery:
		return NewQuerySigner(cfg)
	default:
		return nil, fmt.Errorf("mode %q: path or query", l.Mode)
	}
}

// Build constructs private and public CDN selectors from c, using factories
// for custom line modes (such as "bunny") and built-in HMAC signers for
// "path" (default) and "query".
func (c *CDNConfig) Build(prefix string, factories map[string]SignerFactory) (private, public *CDN, err error) {
	var priv, pub []Line
	names := make(map[string]bool)
	for i, l := range c.Lines {
		if l.Name == "" {
			return nil, nil, fmt.Errorf("s3x: s3.cdn.lines[%d] needs a name", i)
		}
		if names[l.Name] {
			return nil, nil, fmt.Errorf("s3x: duplicate CDN line %q", l.Name)
		}
		names[l.Name] = true
		var s LineSigner
		if f, ok := factories[l.Mode]; ok && f != nil {
			s, err = f(l, prefix)
		} else {
			s, err = l.signer(prefix)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("s3x: s3.cdn line %q: %w", l.Name, err)
		}
		line := Line{Name: l.Name, Signer: s, Weight: l.Weight, Regions: l.Regions, Backup: l.Backup}
		if l.Public {
			pub = append(pub, line)
		} else {
			priv = append(priv, line)
		}
	}
	if len(priv) > 0 {
		if private, err = NewCDNWithConfig(c.ForceBackup, priv...); err != nil {
			return nil, nil, err
		}
	}
	if len(pub) > 0 {
		if public, err = NewCDNWithConfig(c.ForceBackup, pub...); err != nil {
			return nil, nil, err
		}
	}
	return private, public, nil
}

func (c *CDNConfig) build(prefix string) (private, public *CDN, err error) {
	return c.Build(prefix, c.Factories)
}

func (c *CDNConfig) validate() error {
	_, _, err := c.build("")
	return err
}

func (c *CDNConfig) open(prefix string) (*CDN, *CDN, error) {
	return c.build(prefix)
}

// NewCDN builds a selector from lines, including custom signers.
func NewCDN(lines ...Line) (*CDN, error) {
	return NewCDNWithConfig(false, lines...)
}

// NewCDNWithConfig builds a selector from lines with an explicit forceBackup
// flag. When forceBackup is true, backup lines are tried before primary lines.
func NewCDNWithConfig(forceBackup bool, lines ...Line) (*CDN, error) {
	if len(lines) == 0 {
		return nil, fmt.Errorf("s3x: CDN needs at least one line")
	}
	c := &CDN{forceBackup: forceBackup}
	names := make(map[string]bool)
	for _, l := range lines {
		if l.Name == "" || l.Signer == nil {
			return nil, fmt.Errorf("s3x: CDN line needs a name and a signer")
		}
		if names[l.Name] {
			return nil, fmt.Errorf("s3x: duplicate CDN line %q", l.Name)
		}
		names[l.Name] = true
		w := 1
		if l.Weight != nil {
			w = *l.Weight
		}
		if w < 0 || w > 1000000 {
			return nil, fmt.Errorf("s3x: CDN line %q: weight must be 0..1000000", l.Name)
		}
		l.Weight = &w
		regions := make([]string, len(l.Regions))
		for i, r := range l.Regions {
			r = strings.ToLower(strings.TrimSpace(r))
			if r == "" {
				return nil, fmt.Errorf("s3x: CDN line %q: empty region", l.Name)
			}
			regions[i] = r
		}
		l.Regions = regions
		c.lines = append(c.lines, l)
	}
	return c, nil
}

func pickLine(lines []Line) (Line, []Line) {
	total := 0
	for _, l := range lines {
		total += *l.Weight
	}
	n := rand.IntN(total)
	for i, l := range lines {
		if n < *l.Weight {
			rest := slices.Concat(lines[:i], lines[i+1:])
			return l, rest
		}
		n -= *l.Weight
	}
	// Unreachable: every candidate has a positive weight.
	panic("s3x: no CDN line selected")
}

// ordered returns the selected line followed by failover alternatives.
func (c *CDN) ordered(region string) []Line {
	region = strings.ToLower(strings.TrimSpace(region))
	var primarySpecific, primaryGlobal, backupSpecific, backupGlobal []Line
	for _, l := range c.lines {
		if *l.Weight == 0 {
			continue
		}
		specific := region != "" && slices.Contains(l.Regions, region)
		global := len(l.Regions) == 0
		switch {
		case specific && !l.Backup:
			primarySpecific = append(primarySpecific, l)
		case global && !l.Backup:
			primaryGlobal = append(primaryGlobal, l)
		case specific && l.Backup:
			backupSpecific = append(backupSpecific, l)
		case global && l.Backup:
			backupGlobal = append(backupGlobal, l)
		}
	}
	groups := [][]Line{primarySpecific, primaryGlobal, backupSpecific, backupGlobal}
	if c.forceBackup {
		groups = [][]Line{backupSpecific, backupGlobal, primarySpecific, primaryGlobal}
	}
	var out []Line
	for _, group := range groups {
		for len(group) > 0 {
			var l Line
			l, group = pickLine(group)
			out = append(out, l)
		}
	}
	return out
}

// Sign selects a line and signs the request. It returns the first successful
// URL of SignAll, trying other eligible lines when the selected one cannot
// sign the request.
func (c *CDN) Sign(req SignRequest) (string, error) {
	all, err := c.SignAll(req)
	if err != nil {
		return "", err
	}
	return all[0].URL, nil
}

// SignAll signs the selected line first, then alternatives: backup lines,
// followed by other primary lines. Lines that cannot sign this request (for
// example a path line for a root object) are skipped only if another line can.
func (c *CDN) SignAll(req SignRequest) ([]SignedURL, error) {
	lines := c.ordered(req.Region)
	if len(lines) == 0 {
		return nil, fmt.Errorf("s3x: no CDN line available for region %q", req.Region)
	}
	var out []SignedURL
	var errs []error
	for _, l := range lines {
		r := req
		// A directory scope applies to path lines; query lines sign the
		// object itself.
		if o, ok := l.Signer.(ObjectOnlySigner); ok && o.SignsObjectOnly() {
			r.Directory = ""
		}
		u, err := l.Signer.Sign(r)
		if err != nil {
			errs = append(errs, fmt.Errorf("CDN line %q: %w", l.Name, err))
			continue
		}
		out = append(out, SignedURL{URL: u, Line: l.Name})
	}
	if len(out) == 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

// Verify checks a URL against the configured lines and returns the full
// object key.
func (c *CDN) Verify(signedURL string) (string, error) {
	for _, l := range c.lines {
		if v, ok := l.Signer.(LineVerifier); ok {
			if key, err := v.Verify(signedURL); err == nil {
				return key, nil
			}
		}
	}
	return "", ErrInvalidSignature
}

// CDN returns the configured delivery lines of this bucket, or nil.
func (c *Client) CDN() *CDN { return c.cdn.Load() }

// SetCDN atomically replaces the delivery lines of this bucket at runtime
// (for example on a Nacos configuration update).
func (c *Client) SetCDN(cdn *CDN) { c.cdn.Store(cdn) }

// SetCDNs atomically replaces the delivery lines of this bucket and, when a
// public bucket is configured, the public bucket as well.
func (c *Client) SetCDNs(private, public *CDN) {
	c.cdn.Store(private)
	if c.public != nil {
		c.public.cdn.Store(public)
	}
}

// SignOption changes the scope of a CDN signature.
type SignOption func(*signOptions)

type signOptions struct {
	directory string
	set       bool
}

// WithDirectory authorizes a directory (relative to the service prefix) for
// path signing. The signed object must be inside it.
func WithDirectory(dir string) SignOption {
	return func(o *signOptions) {
		o.directory = dir
		o.set = true
	}
}

func (c *Client) signRequest(key, region string, ttl time.Duration, opts []SignOption) (SignRequest, error) {
	if err := c.checkObjectKey(key); err != nil {
		return SignRequest{}, err
	}
	clean := strings.TrimLeft(key, "/")
	if err := checkSignedPath(clean); err != nil {
		return SignRequest{}, err
	}
	req := SignRequest{Key: c.full(clean), TTL: ttl, Region: region}
	var o signOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.set {
		dir := strings.Trim(o.directory, "/")
		if err := checkSignedPath(dir); err != nil {
			return SignRequest{}, err
		}
		if !strings.HasPrefix(clean, dir+"/") {
			return SignRequest{}, fmt.Errorf("s3x: key %q is not inside directory %q", key, o.directory)
		}
		req.Directory = c.full(dir)
	}
	return req, nil
}

// SignWith signs an object of this service with a custom signer, adding the
// service prefix.
func (c *Client) SignWith(signer LineSigner, key string, ttl time.Duration, opts ...SignOption) (string, error) {
	if signer == nil {
		return "", fmt.Errorf("s3x: signer is nil")
	}
	req, err := c.signRequest(key, "", ttl, opts)
	if err != nil {
		return "", err
	}
	return signer.Sign(req)
}

// SignedURL returns a CDN URL for an object, selecting a configured line for
// region. If the selected line cannot sign the object, another eligible line
// is used.
func (c *Client) SignedURL(key, region string, ttl time.Duration, opts ...SignOption) (*SignedURL, error) {
	all, err := c.SignedURLs(key, region, ttl, opts...)
	if err != nil {
		return nil, err
	}
	return &all[0], nil
}

// SignedURLs returns the selected CDN URL followed by failover alternatives.
func (c *Client) SignedURLs(key, region string, ttl time.Duration, opts ...SignOption) ([]SignedURL, error) {
	req, err := c.signRequest(key, region, ttl, opts)
	if err != nil {
		return nil, err
	}
	cdn := c.CDN()
	if cdn == nil {
		return nil, fmt.Errorf("s3x: no CDN lines configured for this bucket (s3.cdn.lines)")
	}
	return cdn.SignAll(req)
}

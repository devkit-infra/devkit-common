package s3x

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

const testSecret = "0123456789abcdef0123456789abcdef"

func weight(n int) *int { return &n }

func TestPathSignatureInheritedByHLS(t *testing.T) {
	cfg := HMACConfig{BaseURL: "https://cdn.example.com/media", Secret: testSecret, Prefix: "svc"}
	s, err := NewPathSigner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1800000000, 0)
	s.now = func() time.Time { return now }
	c := &Client{prefix: "svc"}

	// Path signing refuses to infer a directory unless WithDirectory is passed.
	if _, err := c.SignWith(s, "video/42/master.m3u8", time.Minute); err == nil {
		t.Fatal("path signing without WithDirectory should fail")
	}

	signed, err := c.SignWith(s, "video/42/master.m3u8", time.Minute, WithDirectory("video/42"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(signed, "https://cdn.example.com/media/_signed/") || !strings.HasSuffix(signed, "/svc/video/42/master.m3u8") {
		t.Fatalf("signed: %s", signed)
	}
	base, _ := url.Parse(signed)
	for _, rel := range []string{"720p/index.m3u8", "720p/seg 1.ts", "./audio.m3u8"} {
		ref, _ := url.Parse((&url.URL{Path: rel}).String())
		child := base.ResolveReference(ref)
		key, err := s.Verify(child.String())
		if err != nil {
			t.Errorf("child %s: %v", child, err)
			continue
		}
		if !strings.HasPrefix(key, "svc/video/42/") {
			t.Errorf("child key %q", key)
		}
		if _, err := s.Verify(child.RequestURI()); err != nil {
			t.Errorf("request URI: %v", err)
		}
	}

	prefix := signed[:strings.Index(signed, "/svc/")]
	for _, bad := range []string{
		prefix + "/svc/video/43/master.m3u8",
		prefix + "/svc/video/420/master.m3u8",
		prefix + "/other/video/42/master.m3u8",
		prefix + "/svc/video/42/../43/a.ts",
		prefix + "/svc/video/42/%2e%2e/43/a.ts",
		prefix + "/svc/video/42%2f..%2f43/a.ts",
		prefix + "/svc/video/42/%5c..%5c43/a.ts",
		prefix + "/svc/video/42//a.ts",
		strings.Replace(signed, "cdn.example.com", "evil.example.com", 1),
		strings.Replace(signed, "/media/", "/else/", 1),
		strings.Replace(signed, ".3.", ".2.", 1),
		"https://cdn.example.com/media/svc/video/42/master.m3u8",
	} {
		if key, err := s.Verify(bad); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("accepted %q: %q %v", bad, key, err)
		}
	}

	wide, err := c.SignWith(s, "video/42/playlists/master.m3u8", time.Minute, WithDirectory("video/42"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(strings.Replace(wide, "playlists/master.m3u8", "segments/1.ts", 1)); err != nil {
		t.Errorf("explicit directory: %v", err)
	}
	if _, err := c.SignWith(s, "video/42/a.ts", time.Minute, WithDirectory("video/43")); err == nil {
		t.Error("unrelated directory accepted")
	}
	if _, err := c.SignWith(s, "root.m3u8", time.Minute); err == nil {
		t.Error("root object signed for the whole service")
	}
	if _, err := c.SignWith(s, "video/42/a.ts", 0); err == nil {
		t.Error("zero ttl accepted")
	}

	now = now.Add(time.Minute)
	if _, err := s.Verify(signed); !errors.Is(err, ErrInvalidSignature) {
		t.Errorf("expired signature: %v", err)
	}
}

func TestQuerySignature(t *testing.T) {
	cfg := HMACConfig{BaseURL: "https://cdn.example.com", Secret: testSecret, Prefix: "svc"}
	q, err := NewQuerySigner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{prefix: "svc"}
	signed, err := c.SignWith(q, "/文件/a b?.txt", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	key, err := VerifyQuerySignature(cfg, signed)
	if err != nil || key != "svc/文件/a b?.txt" {
		t.Fatalf("verify %q: %q %v", signed, key, err)
	}
	for _, bad := range []string{
		strings.Replace(signed, "a%20b", "c", 1),
		signed + "&signature=00",
		signed + "&response-content-type=text/html",
		strings.Split(signed, "?")[0],
	} {
		if _, err := VerifyQuerySignature(cfg, bad); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("accepted %q: %v", bad, err)
		}
	}
	wrong := cfg
	wrong.Secret = strings.Repeat("x", 32)
	if _, err := VerifyQuerySignature(wrong, signed); !errors.Is(err, ErrInvalidSignature) {
		t.Errorf("wrong secret: %v", err)
	}
	if _, err := VerifyPathSignature(cfg, signed); !errors.Is(err, ErrInvalidSignature) {
		t.Errorf("query URL verified as path: %v", err)
	}
	p, _ := NewPathSigner(cfg)
	pathURL, err := c.SignWith(p, "dir/a", time.Minute, WithDirectory("dir"))
	if err != nil {
		t.Fatal(err)
	}
	if key, err := VerifyPathSignature(cfg, pathURL); err != nil || key != "svc/dir/a" {
		t.Errorf("path verification: %q %v", key, err)
	}
	// Default CDN line mode is query (single-object authorization): sibling and
	// descendant paths must not verify with the same signature.
	cdnCfg := CDNConfig{Lines: []CDNLineConfig{{Name: "main", BaseURL: "https://cdn.example.com", Secret: testSecret}}}
	privCDN, _, err := cdnCfg.open("svc")
	if err != nil {
		t.Fatal(err)
	}
	defURL, err := privCDN.Sign(SignRequest{Key: "svc/kyc/1001.jpg", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := privCDN.Verify(defURL); err != nil || got != "svc/kyc/1001.jpg" {
		t.Fatalf("default mode verify: %q %v", got, err)
	}
	for _, tampered := range []string{
		strings.Replace(defURL, "1001.jpg", "1002.jpg", 1),
		strings.Replace(defURL, "1001.jpg", "sub/dir/secret.pdf", 1),
	} {
		if _, err := privCDN.Verify(tampered); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("default mode verified tampered URL %q: %v", tampered, err)
		}
	}
	q.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	if _, err := q.Verify(signed); !errors.Is(err, ErrInvalidSignature) {
		t.Errorf("expired query: %v", err)
	}
}

type customSigner struct{ keys []string }

func (s *customSigner) Sign(req SignRequest) (string, error) {
	s.keys = append(s.keys, req.Key)
	return "https://custom.example.com/" + req.Key, nil
}

func TestCDNSelection(t *testing.T) {
	a, b, cn, backup, disabled := &customSigner{}, &customSigner{}, &customSigner{}, &customSigner{}, &customSigner{}
	cdn, err := NewCDN(
		Line{Name: "a", Signer: a, Weight: weight(3)},
		Line{Name: "b", Signer: b, Weight: weight(1)},
		Line{Name: "cn", Signer: cn, Regions: []string{"CN"}},
		Line{Name: "backup", Signer: backup, Backup: true},
		Line{Name: "disabled", Signer: disabled, Weight: weight(0)},
	)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for i := 0; i < 4000; i++ {
		counts[cdn.ordered("us")[0].Name]++
	}
	if counts["a"] < 2700 || counts["a"] > 3300 || counts["b"] < 700 || counts["b"] > 1300 || len(counts) != 2 {
		t.Errorf("weighted distribution: %v", counts)
	}
	got := cdn.ordered("cn")
	if got[0].Name != "cn" || got[1].Name != "backup" || len(got) != 4 {
		t.Errorf("regional order: %+v", got)
	}

	only, err := NewCDN(
		Line{Name: "cn", Signer: cn, Regions: []string{"cn"}},
		Line{Name: "backup", Signer: backup, Backup: true, Regions: []string{"eu"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if got := only.ordered("eu"); len(got) != 1 || got[0].Name != "backup" {
		t.Errorf("backup fallback: %+v", got)
	}
	if _, err := only.Sign(SignRequest{Key: "svc/a", TTL: time.Minute, Region: "us"}); err == nil {
		t.Error("signed without an eligible line")
	}

	c := &Client{prefix: "svc", cdn: cdn}
	u, err := c.SignedURL("video/a.m3u8", "cn", time.Minute)
	if err != nil || u.Line != "cn" || u.URL != "https://custom.example.com/svc/video/a.m3u8" {
		t.Fatalf("custom signer: %+v %v", u, err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				cdn.ordered("us")
			}
		}()
	}
	wg.Wait()
}

func TestConfiguredCDN(t *testing.T) {
	zlogtest.Capture(t)
	t.Setenv("TEST_CDN_SECRET", testSecret)
	var cfg Config
	err := yaml.Unmarshal([]byte(`
source: static
endpoint: http://unused
bucket: assets
cdn:
  lines:
    - name: main
      base_url: https://main.example.com
      secret_env: TEST_CDN_SECRET
      weight: 2
    - name: backup
      base_url: https://backup.example.com
      mode: query
      secret_env: TEST_CDN_SECRET
      backup: true
    - name: public
      base_url: https://public.example.com
      mode: query
      secret_env: TEST_CDN_SECRET
      public: true
`), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	ep := fakeTwo(t)
	c, err := Open(context.Background(), Target{Endpoint: ep, Bucket: "assets", PublicBucket: "public", AccessKey: "k", SecretKey: "s", PathStyle: true}, cfg, "svc")
	if err != nil {
		t.Fatal(err)
	}
	all, err := c.SignedURLs("video/1/master.m3u8", "", time.Minute, WithDirectory("video/1"))
	if err != nil || len(all) != 2 || all[0].Line != "main" || all[1].Line != "backup" {
		t.Fatalf("signed URLs: %+v %v", all, err)
	}
	for _, u := range all {
		key, err := c.CDN().Verify(u.URL)
		if err != nil || key != "svc/video/1/master.m3u8" {
			t.Errorf("verify %+v: %q %v", u, key, err)
		}
	}
	pub, err := c.Public().SignedURL("a.png", "", time.Minute)
	if err != nil || pub.Line != "public" || !strings.HasPrefix(pub.URL, "https://public.example.com/svc/a.png?") {
		t.Fatalf("public CDN: %+v %v", pub, err)
	}

	for name, mutate := range map[string]func(*CDNLineConfig){
		"short secret": func(l *CDNLineConfig) { l.SecretEnv = ""; l.Secret = "short" },
		"missing env":  func(l *CDNLineConfig) { l.SecretEnv = "TEST_CDN_MISSING" },
		"both secrets": func(l *CDNLineConfig) { l.Secret = testSecret },
		"bad mode":     func(l *CDNLineConfig) { l.Mode = "other" },
		"bad url":      func(l *CDNLineConfig) { l.BaseURL = "ftp://cdn.example.com" },
		"bad weight":   func(l *CDNLineConfig) { l.Weight = weight(-1) },
		"no name":      func(l *CDNLineConfig) { l.Name = "" },
	} {
		l := cfg.CDN.Lines[0]
		mutate(&l)
		bad := cfg
		bad.CDN = &CDNConfig{Lines: []CDNLineConfig{l}}
		if err := bad.Validate(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

package s3x

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPathSignatureRejectsExtraQuery(t *testing.T) {
	cfg := HMACConfig{BaseURL: "https://cdn.example.com", Secret: testSecret, Prefix: "svc"}
	s, err := NewPathSigner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := s.Sign(SignRequest{Key: "svc/video/a.m3u8", Directory: "svc/video", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(signed); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"?", "?response-content-type=text/html", "?v=1", "?%zz", "?a=1;b=2"} {
		if _, err := s.Verify(signed + suffix); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("accepted suffix %q: %v", suffix, err)
		}
		if _, err := VerifyPathSignature(cfg, signed+suffix); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("VerifyPathSignature accepted suffix %q: %v", suffix, err)
		}
	}

	cfg.AllowedPathQuery = []string{"v"}
	allowed, err := NewPathSigner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := allowed.Verify(signed + "?v=1"); err != nil {
		t.Errorf("allowed parameter: %v", err)
	}
	for _, suffix := range []string{"?v=1&response-content-type=text/html", "?v=1&v=2", "?"} {
		if _, err := allowed.Verify(signed + suffix); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("allowlist accepted suffix %q: %v", suffix, err)
		}
	}

	// The existing signature format is unchanged.
	token := strings.Split(strings.Split(signed, "/_signed/")[1], "/")[0]
	parts := strings.Split(token, ".")
	h := hmac.New(sha256.New, []byte(testSecret))
	for _, f := range []string{"devkit-s3x-v1", "path", "svc", "svc/video", parts[0]} {
		fmt.Fprintf(h, "%d:%s", len(f), f)
	}
	if parts[2] != hex.EncodeToString(h.Sum(nil)) {
		t.Error("HMAC signature format changed")
	}
}

type objectOnlySigner struct{}

func (objectOnlySigner) SignsObjectOnly() bool { return true }
func (objectOnlySigner) Sign(req SignRequest) (string, error) {
	if req.Directory != "" {
		return "", errors.New("directory not supported")
	}
	return "https://object.example.com/" + req.Key, nil
}

func TestCDNSignFallsBackToAnotherLine(t *testing.T) {
	path, err := NewPathSigner(HMACConfig{BaseURL: "https://path.example.com", Secret: testSecret, Prefix: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	query, err := NewQuerySigner(HMACConfig{BaseURL: "https://query.example.com", Secret: testSecret, Prefix: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	cdn, err := NewCDN(Line{Name: "path", Signer: path}, Line{Name: "query", Signer: query, Backup: true})
	if err != nil {
		t.Fatal(err)
	}
	u, err := cdn.Sign(SignRequest{Key: "svc/root.txt", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(u, "https://query.example.com/") {
		t.Errorf("fallback URL = %s", u)
	}

	onlyQuery, err := NewCDN(Line{Name: "query", Signer: query})
	if err != nil {
		t.Fatal(err)
	}
	req := SignRequest{Key: "svc/video/a.m3u8", Directory: "svc/video", TTL: time.Minute}
	if _, err := onlyQuery.Sign(req); err != nil {
		t.Errorf("query line with directory: %v", err)
	}
	custom, err := NewCDN(Line{Name: "custom", Signer: objectOnlySigner{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := custom.Sign(req); err != nil {
		t.Errorf("custom object-only line: %v", err)
	}

	failing, err := NewCDN(Line{Name: "path", Signer: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failing.Sign(SignRequest{Key: "svc/root.txt", TTL: time.Minute}); err == nil {
		t.Error("Sign succeeded although no line could sign")
	}
}

// A caller that forgot WithDirectory used to get the next line's URL: with a
// path line in front and a query line as backup, every request went to the
// backup CDN and nothing said so.
func TestCDNDoesNotSkipAPathLineThatLacksTheDirectory(t *testing.T) {
	path, err := NewPathSigner(HMACConfig{BaseURL: "https://path.example.com", Secret: testSecret, Prefix: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	query, err := NewQuerySigner(HMACConfig{BaseURL: "https://query.example.com", Secret: testSecret, Prefix: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	for name, lines := range map[string][]Line{
		"path line selected":       {{Name: "main", Signer: path}, {Name: "backup", Signer: query, Backup: true}},
		"path line as alternative": {{Name: "main", Signer: query}, {Name: "backup", Signer: path, Backup: true}},
	} {
		cdn, err := NewCDN(lines...)
		if err != nil {
			t.Fatal(err)
		}
		all, err := cdn.SignAll(SignRequest{Key: "svc/video/42/master.m3u8", TTL: time.Minute})
		if !errors.Is(err, ErrDirectoryRequired) || !strings.Contains(fmt.Sprint(err), `CDN line "`) {
			t.Errorf("%s, no directory: %+v %v, want ErrDirectoryRequired naming the line", name, all, err)
		}
		all, err = cdn.SignAll(SignRequest{Key: "svc/video/42/master.m3u8", Directory: "svc/video/42", TTL: time.Minute})
		if err != nil || len(all) != 2 || all[0].Line != "main" || all[1].Line != "backup" {
			t.Errorf("%s, with the directory: %+v %v", name, all, err)
		}
		// No path line can sign an object at the root of the service: that
		// is the object's property, and the other line answers.
		all, err = cdn.SignAll(SignRequest{Key: "svc/root.txt", TTL: time.Minute})
		if err != nil || len(all) != 1 || !strings.HasPrefix(all[0].URL, "https://query.example.com/") {
			t.Errorf("%s, root object: %+v %v", name, all, err)
		}
	}
}

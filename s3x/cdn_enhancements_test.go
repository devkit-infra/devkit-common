package s3x

import (
	"context"
	"sync"
	"testing"
	"time"
)

type customSignerFunc func(SignRequest) (string, error)

func (f customSignerFunc) Sign(req SignRequest) (string, error) { return f(req) }

func TestCDNOrderForceBackupAndHotSwap(t *testing.T) {
	mk := func(base string) LineSigner {
		s, err := NewPathSigner(HMACConfig{BaseURL: base, Secret: testSecret, Prefix: "svc"})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	lines := []Line{
		{Name: "v3_cn", Signer: mk("https://v3.example.com"), Regions: []string{"cn"}},
		{Name: "v1_cf", Signer: mk("https://v1.example.com")},
		{Name: "v2_cn_bak", Signer: mk("https://v2cn.example.com"), Regions: []string{"cn"}, Backup: true},
		{Name: "v2_bunny", Signer: mk("https://v2.example.com"), Backup: true},
	}

	normal, err := NewCDNWithConfig(false, lines...)
	if err != nil {
		t.Fatal(err)
	}
	got := normal.ordered("cn")
	wantNormal := []string{"v3_cn", "v1_cf", "v2_cn_bak", "v2_bunny"}
	if len(got) != len(wantNormal) {
		t.Fatalf("normal order len=%d, want %d", len(got), len(wantNormal))
	}
	for i, name := range wantNormal {
		if got[i].Name != name {
			t.Fatalf("normal[%d] = %q, want %q (all=%+v)", i, got[i].Name, name, got)
		}
	}

	forced, err := NewCDNWithConfig(true, lines...)
	if err != nil {
		t.Fatal(err)
	}
	if !forced.ForceBackup() {
		t.Fatal("ForceBackup() = false, want true")
	}
	got = forced.ordered("cn")
	wantForced := []string{"v2_cn_bak", "v2_bunny", "v3_cn", "v1_cf"}
	for i, name := range wantForced {
		if got[i].Name != name {
			t.Fatalf("forced[%d] = %q, want %q (all=%+v)", i, got[i].Name, name, got)
		}
	}

	// Build with custom SignerFactory.
	cfg := CDNConfig{
		ForceBackup: true,
		Lines: []CDNLineConfig{
			{Name: "v1", BaseURL: "https://v1.example.com", Secret: testSecret},
			{Name: "v2", BaseURL: "https://v2.example.com", Mode: "bunny", Backup: true},
		},
	}
	priv, pub, err := cfg.Build("svc", map[string]SignerFactory{
		"bunny": func(line CDNLineConfig, prefix string) (LineSigner, error) {
			return customSignerFunc(func(req SignRequest) (string, error) {
				return line.BaseURL + "/bcdn/" + req.Key, nil
			}), nil
		},
	})
	if err != nil || priv == nil || pub != nil {
		t.Fatalf("Build with factory: priv=%v pub=%v err=%v", priv, pub, err)
	}
	urls, err := priv.SignAll(SignRequest{Key: "svc/videos/1/master.m3u8", TTL: time.Minute})
	if err != nil || len(urls) != 2 || urls[0].Line != "v2" || urls[1].Line != "v1" {
		t.Fatalf("SignAll force_backup: %+v err=%v", urls, err)
	}

	// Concurrent SetCDN and SignedURLs under -race.
	c := &Client{prefix: "svc"}
	c.SetCDN(normal)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if _, err := c.SignedURLs("videos/1/master.m3u8", "cn", time.Minute); err != nil {
					t.Errorf("SignedURLs: %v", err)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 200; j++ {
			if j%2 == 0 {
				c.SetCDN(forced)
			} else {
				c.SetCDN(normal)
			}
		}
	}()
	wg.Wait()

	// Config.Validate and Open support custom mode via CDNConfig.Factories, and reject when missing.
	customCfg := Config{
		Source:   SourceStatic,
		Endpoint: "http://unused",
		Bucket:   "assets",
		CDN: &CDNConfig{
			Lines: []CDNLineConfig{
				{Name: "v2", BaseURL: "https://v2.example.com", Mode: "bunny"},
			},
		},
	}
	if err := customCfg.Validate(); err == nil {
		t.Fatal("Validate should fail for custom mode without factory")
	}
	customCfg.CDN.Factories = map[string]SignerFactory{
		"bunny": func(line CDNLineConfig, prefix string) (LineSigner, error) {
			return customSignerFunc(func(req SignRequest) (string, error) {
				return line.BaseURL + "/bcdn/" + req.Key, nil
			}), nil
		},
	}
	if err := customCfg.Validate(); err != nil {
		t.Fatalf("Validate with factory: %v", err)
	}
	ep := fakeTwo(t)
	customCfg.Endpoint = ep
	customCfg.PublicBucket = "public"
	cli, err := Open(context.Background(), customCfg.Static(), customCfg, "svc")
	if err != nil {
		t.Fatalf("Open with factory: %v", err)
	}
	u, err := cli.SignedURL("videos/1/master.m3u8", "", time.Minute)
	if err != nil || u.Line != "v2" || u.URL != "https://v2.example.com/bcdn/svc/videos/1/master.m3u8" {
		t.Fatalf("SignedURL with factory: %+v err=%v", u, err)
	}

	// SetCDNs atomically updates both private and public buckets.
	cli.SetCDNs(normal, forced)
	if cli.CDN() != normal || cli.Public().CDN() != forced {
		t.Fatalf("SetCDNs did not update both buckets: priv=%v pub=%v", cli.CDN(), cli.Public().CDN())
	}
}

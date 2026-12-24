package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTakeoverMarkerGoldenContract(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "takeover_marker.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m TakeoverMarker
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if m.Version != TakeoverVersion || m.Service != "ser-order" || m.Tag != "alice" || m.Env != "dev" || m.PID != 42424 {
		t.Fatalf("decoded marker: %+v", m)
	}
	if m.Rewrite["nacos.infra.svc.cluster.local:8848"] != "127.0.0.1:18848" || m.Services["ser-wallet"] != "127.0.0.1:9100" {
		t.Fatalf("maps: rewrite=%v services=%v", m.Rewrite, m.Services)
	}
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var wantMap, gotMap map[string]any
	if err := json.Unmarshal(raw, &wantMap); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &gotMap); err != nil {
		t.Fatal(err)
	}
	if len(wantMap) != len(gotMap) {
		t.Fatalf("key count mismatch: golden=%v marshaled=%v", wantMap, gotMap)
	}
	for k := range wantMap {
		if _, ok := gotMap[k]; !ok {
			t.Fatalf("marshaled marker missing key %q", k)
		}
	}
}

func TestTakeoverRejectsUnsupportedVersion(t *testing.T) {
	root := t.TempDir()
	svcDir := filepath.Join(root, "ser-order")
	if err := os.MkdirAll(filepath.Join(svcDir, "conf"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(svcDir, ".devkit"), 0o755); err != nil {
		t.Fatal(err)
	}
	future := TakeoverMarker{
		Version:   TakeoverVersion + 1,
		Service:   "ser-order",
		Tag:       "alice",
		Env:       "dev",
		PID:       os.Getpid(),
		Heartbeat: time.Now().UTC(),
	}
	b, _ := json.Marshal(future)
	if err := os.WriteFile(filepath.Join(svcDir, ".devkit", "takeover.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}

	oldOff := takeoverOff.Load()
	takeoverOff.Store(false)
	takeoverOnce = sync.Once{}
	takeover = nil
	takeoverNote = ""
	t.Cleanup(func() {
		takeoverOff.Store(oldOff)
		takeoverOnce = sync.Once{}
		takeover = nil
		takeoverNote = ""
	})

	t.Setenv(DirEnv, filepath.Join(svcDir, "conf"))
	t.Setenv(EnvVar, "")
	if got := Takeover(); got != nil {
		t.Fatalf("accepted unsupported marker version: %+v", got)
	}
	if why := TakeoverIgnored(); !strings.Contains(why, "marker version") {
		t.Fatalf("expected version mismatch note, got %q", why)
	}
}

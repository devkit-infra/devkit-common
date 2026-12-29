package nacosx_test

import (
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"

	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type fallbackConfig struct {
	config_client.IConfigClient
	mu       sync.Mutex
	content  string
	err      error
	listener func(string, string, string, string)
}

func (f *fallbackConfig) GetConfig(vo.ConfigParam) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.content, f.err
}

func (f *fallbackConfig) ListenConfig(p vo.ConfigParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listener = p.OnChange
	return nil
}

func (f *fallbackConfig) CloseClient() {}

func (f *fallbackConfig) set(content string, err error) {
	f.mu.Lock()
	f.content, f.err = content, err
	f.mu.Unlock()
}

func TestStrictRefetchFailureDeliversToOtherSubscribers(t *testing.T) {
	zlogtest.Discard(t)
	f := &fallbackConfig{content: "a"}
	c := nacosx.NewFrom(nacosx.Config{}, nil, f)
	defer c.Close()

	var strict, normal []string
	failures := 0
	_, sub, err := c.WatchRaw("shared.yaml", func(v string) { strict = append(strict, v) }, func(error) { failures++ })
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err := c.OnChange("shared.yaml", func(v string) { normal = append(normal, v) }); err != nil {
		t.Fatal(err)
	}
	check := func(step string, wantStrict, wantNormal []string) {
		t.Helper()
		if !reflect.DeepEqual(strict, wantStrict) || !reflect.DeepEqual(normal, wantNormal) {
			t.Fatalf("%s: strict=%v normal=%v; want strict=%v normal=%v", step, strict, normal, wantStrict, wantNormal)
		}
	}

	down := errors.New("down")
	f.set("b", down)
	f.listener("", "", "shared.yaml", "b")
	check("failed refetch", nil, []string{"b"})
	f.listener("", "", "shared.yaml", "b")
	check("duplicate push", nil, []string{"b"})
	if failures != 2 {
		t.Errorf("strict errors = %d, want 2", failures)
	}

	// The server confirms the same content: the strict subscriber must get it.
	f.set("b", nil)
	if err := sub.Refresh(); err != nil {
		t.Fatal(err)
	}
	check("recovered", []string{"b"}, []string{"b"})

	// A pushed change turns out not to be the server's content.
	f.set("c", down)
	f.listener("", "", "shared.yaml", "c")
	check("second failure", []string{"b"}, []string{"b", "c"})
	f.set("b", nil)
	if err := sub.Refresh(); err != nil {
		t.Fatal(err)
	}
	check("server unchanged", []string{"b"}, []string{"b", "c", "b"})

	f.set("", down)
	f.listener("", "", "shared.yaml", "")
	check("deleted while failing", []string{"b"}, []string{"b", "c", "b", ""})
	f.set("d", nil)
	f.listener("", "", "shared.yaml", "d")
	check("next successful push", []string{"b", "d"}, []string{"b", "c", "b", "", "d"})
}

package hertzx

import (
	"errors"
	"testing"
	"time"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestDeregisterWaitIndependentOfDeregistration(t *testing.T) {
	failed := errors.New("failed")
	for _, tc := range []struct {
		name          string
		deregisterErr error
		serverErr     error
		wait          time.Duration
		wantWait      bool
	}{
		{name: "deregistered", wait: 80 * time.Millisecond, wantWait: true},
		{name: "deregistration failed", deregisterErr: failed, wait: 80 * time.Millisecond, wantWait: true},
		{name: "server failed", serverErr: failed, wait: 80 * time.Millisecond},
		{name: "server and deregistration failed", deregisterErr: failed, serverErr: failed, wait: 80 * time.Millisecond},
		{name: "wait disabled", deregisterErr: failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := zlogtest.Capture(t)
			var cfg Config
			wait := config.Duration(tc.wait)
			cfg.Shutdown.DeregisterWait = &wait
			calls := 0
			start := time.Now()
			deregisterAndWait(cfg, func() error {
				calls++
				return tc.deregisterErr
			}, tc.serverErr)
			if calls != 1 {
				t.Errorf("deregistered %d times", calls)
			}
			waited := logs.Has("INFO", "deregistered; still serving while callers refresh their instance lists")
			if waited != tc.wantWait {
				t.Errorf("waited=%v, want %v: %s", waited, tc.wantWait, logs)
			}
			if tc.wantWait && time.Since(start) < tc.wait {
				t.Errorf("returned after %s, want at least %s", time.Since(start), tc.wait)
			}
			if warned := logs.Has("WARN", "could not deregister from Nacos"); warned != (tc.deregisterErr != nil) {
				t.Errorf("unexpected deregistration warning: %s", logs)
			}
		})
	}
}

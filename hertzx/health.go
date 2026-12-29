package hertzx

import (
	"os"
	"sync"

	"github.com/devkit-infra/devkit-common/kitexx"
)

// relayStop marks the instance draining as soon as a termination signal
// arrives, even while the server is still starting or registering, and then
// forwards the signal to the server loop. Probes are served on the metrics
// listener rather than the public HTTP service port.
func relayStop(stop <-chan os.Signal, health *kitexx.Health) (<-chan os.Signal, func()) {
	out := make(chan os.Signal, 1)
	done := make(chan struct{})
	go func() {
		select {
		case s, ok := <-stop:
			health.BeginShutdown()
			if !ok {
				close(out)
				return
			}
			out <- s
		case <-done:
		}
	}()
	var once sync.Once
	return out, func() { once.Do(func() { close(done) }) }
}

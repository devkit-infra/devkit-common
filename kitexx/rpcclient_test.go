package kitexx

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/client/genericclient"
	"github.com/cloudwego/kitex/pkg/circuitbreak"
	"github.com/cloudwego/kitex/pkg/generic"
	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/pkg/utils"
	"github.com/cloudwego/kitex/server"
	"github.com/cloudwego/kitex/server/genericserver"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

func TestRetryOnlyUnsent(t *testing.T) {
	yes := []error{kerrors.ErrGetConnection, kerrors.ErrNoConnection, kerrors.ErrNoDestAddress, kerrors.ErrNoDestService}
	for _, e := range yes {
		if !retryOnlyUnsent(context.Background(), e, nil) {
			t.Errorf("%v should be retried", e)
		}
	}
	no := []error{kerrors.ErrRPCTimeout, kerrors.ErrRemoteOrNetwork, kerrors.NewBizStatusError(2001, "x"), errors.New("boom"), kerrors.ErrCircuitBreak}
	for _, e := range no {
		if retryOnlyUnsent(context.Background(), e, nil) {
			t.Errorf("%v must not be retried: the call may have run", e)
		}
	}
	var c RPCClientConfig
	if c.retries() != 1 || !c.breaker() {
		t.Error("defaults: one retry, breaker on")
	}
	zero, off := 0, false
	c = RPCClientConfig{Retries: &zero, Breaker: &off}
	if len(rpcClientOptions(Config{RPCClient: c})) != 2 {
		t.Error("retries 0 and breaker false leave only the two timeouts")
	}
	six := 6
	if _, err := ClientOptions(Config{RegistryDisabled: true, RPCClient: RPCClientConfig{Retries: &six}}); err == nil || !strings.Contains(err.Error(), "rpc_client.retries") {
		t.Errorf("retries over Kitex's limit is a configuration error, not its panic: %v", err)
	}
}

// slowAnswer is Answer with a handler that takes longer than the caller
// waits, and counts its runs.
type slowAnswer struct {
	takes time.Duration
	ran   atomic.Int32
}

func (h *slowAnswer) GenericCall(context.Context, string, any) (any, error) {
	h.ran.Add(1)
	time.Sleep(h.takes)
	return `{"said":"ok"}`, nil
}

// TestTimedOutCallIsSentOnce: a call that timed out may have run, so the
// framework does not send it again. Through a real Kitex client and server:
// the rule is Kitex's retryer's to apply, and it has a default of its own
// for timeouts that a test of retryOnlyUnsent alone never meets.
func TestTimedOutCallIsSentOnce(t *testing.T) {
	zlogtest.Discard(t)
	const svc = "answer-slow"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := &slowAnswer{takes: 500 * time.Millisecond}
	svr := genericserver.NewServer(h, answerGeneric(t), server.WithListener(ln),
		server.WithServerBasicInfo(&rpcinfo.EndpointBasicInfo{ServiceName: svc}),
		server.WithMetaHandler(transmeta.ServerTTHeaderHandler), server.WithExitWaitTime(100*time.Millisecond))
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = svr.Run() }()
	t.Cleanup(func() { _ = svr.Stop(); <-stopped })

	var cfg Config
	cfg.RegistryDisabled = true
	cfg.Service.Name = "caller"
	cfg.RPCClient.Timeout = config.Duration(150 * time.Millisecond)
	opts, err := ClientOptions(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cli, err := genericclient.NewClient(svc, answerGeneric(t), append(opts, client.WithHostPorts(ln.Addr().String()))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	if _, err = cli.GenericCall(context.Background(), "Answer", `{"what":"slow"}`); !kerrors.IsTimeoutError(err) {
		t.Fatalf("want a timeout, got %v", err)
	}
	time.Sleep(2 * h.takes) // a second attempt would have started by now
	if n := h.ran.Load(); n != 1 {
		t.Fatalf("one call, the handler ran %d times", n)
	}
}

// TestEveryClientHasItsOwnBreaker: the options of one rpcClientOptions call
// give every client they are applied to a circuit-breaker suite of its own.
// Before, all clients of the process shared one, which a client's Close or
// finalizer closed for all of them (TestClientsComeAndGoWithoutARace).
func TestEveryClientHasItsOwnBreaker(t *testing.T) {
	opts := rpcClientOptions(Config{})
	a, b := breakerSuiteOf(opts), breakerSuiteOf(opts)
	if a == nil || b == nil || a == b {
		t.Fatalf("two clients made from the same options, two suites: %p %p", a, b)
	}
	off := false
	if breakerSuiteOf(rpcClientOptions(Config{RPCClient: RPCClientConfig{Breaker: &off}})) != nil {
		t.Fatal("breaker: false, no suite")
	}
}

// breakerSuiteOf is the circuit-breaker suite opts give one client. The
// options are applied to a bare client.Options, where the timeout options
// panic (they need the RPC config Kitex makes in NewClient) and are skipped.
func breakerSuiteOf(opts []client.Option) *circuitbreak.CBSuite {
	var o client.Options
	for _, opt := range opts {
		func() {
			defer func() { _ = recover() }()
			opt.F(&o, &utils.Slice{})
		}()
	}
	return o.CBSuite
}

// TestClientsComeAndGoWithoutARace makes clients the way services do (one
// ClientOptions slice for several clients, as a gateway's deps; app.Setup
// again and again, as handler tests) while earlier ones are closed or
// collected. Kitex closes a client's circuit-breaker suite in Close and in
// the finalizer of a collected client (kitex v0.16.3 client/client.go);
// while every client of the process shared one suite, that Close raced with
// the next client setting the suite up, and it stopped the breakers of the
// clients still in use. The race shows only under go test -race.
func TestClientsComeAndGoWithoutARace(t *testing.T) {
	zlogtest.Discard(t)
	const svc = "answer-race"
	addr := startAnswer(t, svc)
	var cfg Config
	cfg.RegistryDisabled = true
	cfg.Service.Name = "caller"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var closing sync.WaitGroup
	defer closing.Wait()
	for round := 0; round < 10; round++ {
		opts, err := ClientOptions(cfg)
		if err != nil {
			t.Fatal(err)
		}
		opts = append(opts, client.WithHostPorts(addr))
		// a Kitex client that is closed while the next round makes its clients
		g := answerGeneric(t)
		kc, err := client.NewClient(generic.ServiceInfoWithGeneric(g), append([]client.Option{client.WithGeneric(g), client.WithDestService(svc)}, opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		// and two made from the same options and used, then left to the
		// garbage collector, whose finalizers close the Kitex clients behind them
		for i := 0; i < 2; i++ {
			cli, err := genericclient.NewClient(svc, answerGeneric(t), opts...)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := cli.GenericCall(ctx, "Answer", `{"what":"ok"}`); err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
		closing.Add(1)
		go func() {
			defer closing.Done()
			if err := kc.(interface{ Close() error }).Close(); err != nil {
				t.Error(err)
			}
		}()
		runtime.GC()
	}
}

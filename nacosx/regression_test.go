package nacosx

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdklogger "github.com/nacos-group/nacos-sdk-go/v2/common/logger"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"go.uber.org/zap/zapcore"

	"github.com/devkit-infra/devkit-common/zlog"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

var (
	watchRaceCfg     *fakeConfig
	watchRaceStarted atomic.Bool
)

type invalidOnWatch struct {
	N int `yaml:"n"`
}

func (a *invalidOnWatch) Validate() error {
	if watchRaceStarted.CompareAndSwap(false, true) {
		go watchRaceCfg.publish("race.yaml", "n: 2\n")
		time.Sleep(80 * time.Millisecond)
	}
	return errors.New("not valid")
}

func TestWatchInitialDecodeFailureDoesNotDeadlock(t *testing.T) {
	zlogtest.Discard(t)
	c, _, cfg := newTestClient(t)
	watchRaceCfg = cfg
	watchRaceStarted.Store(false)
	cfg.set("race.yaml", "n: 1\n")

	done := make(chan error, 1)
	go func() {
		_, err := Watch[invalidOnWatch](c, "race.yaml")
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected validation failure")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Watch deadlocked on initial decode error while concurrent push arrived")
	}
}

type refusingNaming struct {
	*fakeNaming
	subErr       error
	unsubscribed atomic.Int32
}

func (r *refusingNaming) RegisterInstance(vo.RegisterInstanceParam) (bool, error) {
	return false, nil
}

func (r *refusingNaming) DeregisterInstance(vo.DeregisterInstanceParam) (bool, error) {
	return false, nil
}

func (r *refusingNaming) Subscribe(p *vo.SubscribeParam) error {
	if r.subErr != nil {
		return r.subErr
	}
	return r.fakeNaming.Subscribe(p)
}

func (r *refusingNaming) Unsubscribe(p *vo.SubscribeParam) error {
	r.unsubscribed.Add(1)
	return r.fakeNaming.Unsubscribe(p)
}

func TestRegisterChecksSuccessFlagAndFailedSubscribeUnsubscribes(t *testing.T) {
	t.Setenv("APP_ENV", "test")
	logs := zlogtest.Capture(t)
	rn := &refusingNaming{fakeNaming: newFakeNaming(), subErr: errors.New("timeout")}
	c := NewFrom(Config{Addrs: []string{"n1:8848"}}, rn, nil)
	defer c.Close()

	if _, err := c.Register(Registration{Service: "ser-user", Addr: "10.0.0.5:8888"}); err == nil {
		t.Fatal("Register succeeded when SDK returned (false, nil)")
	}
	if logs.Has("INFO", "registered in Nacos") {
		t.Fatal("logged registration despite SDK rejection")
	}
	if _, err := c.Instances("ser-user"); err == nil {
		t.Fatal("expected subscribe error")
	}
	if rn.unsubscribed.Load() != 1 {
		t.Fatalf("failed Subscribe did not Unsubscribe callback: got %d", rn.unsubscribed.Load())
	}
}

func TestSubscriberAndHookReentrancy(t *testing.T) {
	zlogtest.Discard(t)
	c, naming, cfg := newTestClient(t)
	naming.push("ser-user", inst("10.0.0.5", true))

	subDone := make(chan struct{})
	go func() {
		defer close(subDone)
		if err := c.Subscribe("ser-user", func([]Instance) {
			_, _ = c.Instances("ser-user")
		}); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-subDone:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber calling Instances deadlocked")
	}

	cfg.set("game.yaml", "battle:\n  max_level: 60\n")
	type gameCfg struct {
		Battle struct {
			MaxLevel int `yaml:"max_level"`
		} `yaml:"battle"`
	}
	v, err := Watch[gameCfg](c, "game.yaml")
	if err != nil {
		t.Fatal(err)
	}
	v.OnChange(func(_, _ *gameCfg) {
		v.OnChange(func(_, _ *gameCfg) {})
	})
	hookDone := make(chan struct{})
	go func() {
		defer close(hookDone)
		cfg.publish("game.yaml", "battle:\n  max_level: 80\n")
	}()
	select {
	case <-hookDone:
	case <-time.After(2 * time.Second):
		t.Fatal("hook calling OnChange deadlocked")
	}
}

func TestSecretMaskingAndForwardedLoopbackGuard(t *testing.T) {
	for _, k := range []string{
		"redis.pass", "smtp.pass", "tls.passphrase", "mysql.dsn",
		"alert.webhook", "feishu.webhook_url", "auth", "http.authorization",
		"session.cookie", "pay.salt", "totp.seed", "sign.keys", "aes_keys",
		"tls.key_pem", "oss.ak", "oss.sk", "jwt.hmac", "pin", "otp", "license",
	} {
		if !isSecret(k) {
			t.Errorf("isSecret(%q) = false, want true", k)
		}
	}
	for _, safe := range []string{"hotkeys", "keyword", "bypass", "author"} {
		if isSecret(safe) {
			t.Errorf("isSecret(%q) = true, want false", safe)
		}
	}
	doc := flatten("x.yaml",
		"mysql:\n  dsn: \"app:Sup3rS3cret@tcp(10.0.0.9:3306)/game\"\n"+
			"amqp:\n  uri: \"amqp://guest:Sup3rS3cret@10.0.0.9:5672/\"\n"+
			"users:\n  - {name: admin, password: Sup3rS3cret, 1: x}\n")
	js, err := settings(doc).MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(js), "Sup3rS3cret") {
		t.Fatalf("secret leaked in settings JSON: %s", js)
	}

	// CheckRegistration refuses a loopback port recorded in ~/.devkit/forwards/<pid>.json.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("APP_ENV", "local")
	fdir := filepath.Join(home, ".devkit", "forwards")
	if err := os.MkdirAll(fdir, 0o700); err != nil {
		t.Fatal(err)
	}
	rec, _ := json.Marshal(forwardRecord{PID: os.Getpid(), Target: "takeover@dev-node", Ports: []int{18848, 19848}})
	if err := os.WriteFile(filepath.Join(fdir, "live.json"), rec, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := (Config{Addrs: []string{"127.0.0.1:18848"}}).CheckRegistration(); err == nil || !strings.Contains(err.Error(), "forwarded") {
		t.Fatalf("expected forwarded loopback refusal, got %v", err)
	}
	off := false
	if err := (Config{Addrs: []string{"127.0.0.1:18848"}, Register: &off}).CheckRegistration(); err != nil {
		t.Fatalf("register: false must pass on forwarded loopback: %v", err)
	}
}

func fakeHTTPNacosServer(t *testing.T, grpcMode string, metrics http.HandlerFunc) string {
	t.Helper()
	for i := 0; i < 50; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		g, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port+grpcPortOffset))
		if err != nil {
			l.Close()
			continue
		}
		if grpcMode == "refuse" {
			g.Close()
		} else {
			var mu sync.Mutex
			var conns []net.Conn
			go func() {
				for {
					conn, err := g.Accept()
					if err != nil {
						return
					}
					mu.Lock()
					conns = append(conns, conn)
					mu.Unlock()
				}
			}()
			t.Cleanup(func() {
				g.Close()
				mu.Lock()
				for _, conn := range conns {
					_ = conn.Close()
				}
				mu.Unlock()
			})
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/nacos/v1/auth/users/login", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"accessToken":"eyJhbGciOiJIUzI1NiJ9.SECRET-NACOS-JWT.sig","tokenTtl":18000,"globalAdmin":false}`)
		})
		mux.HandleFunc("/nacos/v1/ns/operator/metrics", metrics)
		srv := httptest.NewUnstartedServer(mux)
		srv.Listener.Close()
		srv.Listener = l
		srv.Start()
		t.Cleanup(srv.Close)
		return l.Addr().String()
	}
	t.Skip("no free port pair")
	return ""
}

func TestSDKTokenRedactionGRPCOutageAndCloseSafety(t *testing.T) {
	resetOutage(t)
	t.Cleanup(func() {
		sdklogger.SetLogger(&sdkLogger{l: zlog.New(zlog.Options{Output: io.Discard}), min: zapcore.ErrorLevel})
	})
	logs := zlogtest.Capture(t)
	sdklogger.SetLogger(&sdkLogger{l: zlog.With(zlog.Str("logger", "nacos-sdk")), min: zapcore.WarnLevel})

	addr := fakeHTTPNacosServer(t, "hang", func(w http.ResponseWriter, r *http.Request) {
		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()
	})
	cfg := Config{Addrs: []string{addr}, Username: "svc", Password: "pw", CacheDir: t.TempDir()}
	naming, err := newNamingClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := NewFrom(cfg, naming, nil)
	outage.report(c, c.serverHealthy(), 2*healthInterval)
	_ = c.Close()

	if strings.Contains(logs.String(), "SECRET-NACOS-JWT") {
		t.Fatalf("Nacos access token leaked into logs:\n%s", logs)
	}

	// gRPC closed while HTTP metrics says UP: must not declare connection restored, and Close with WatchServices must not race.
	resetOutage(t)
	logs2 := zlogtest.Capture(t)
	t.Setenv("APP_ENV", "test")
	origP := probeFunc
	probeFunc = func(Config, time.Duration) error { return nil }
	defer func() { probeFunc = origP }()

	addr2 := fakeHTTPNacosServer(t, "refuse", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"status":"UP"}`)
	})
	c2, err := New(Config{Addrs: []string{addr2}, CacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	c2.WatchServices(40 * time.Millisecond)
	c2.wg.Add(1)
	go func() {
		defer c2.wg.Done()
		c2.watchConnection(100 * time.Millisecond)
	}()
	time.Sleep(600 * time.Millisecond)
	_ = c2.Close()
	// Let the SDK's asynchronous gRPC reconnect/keepalive goroutines observe
	// CloseClient() before later tests replace the process-wide sdklogger.
	time.Sleep(100 * time.Millisecond)

	for _, r := range logs2.Records() {
		if strings.HasPrefix(r.Msg, "nacos connection restored") {
			t.Fatalf("falsely logged connection restored while gRPC port remained down:\n%s", logs2)
		}
	}
}

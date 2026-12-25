package httpx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"syscall"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// ErrCircuitOpen: the provider has been failing and the breaker is open;
// the call was not sent. It is fast: the alternative, with a provider that
// is down, is every request waiting out every attempt's timeout.
var ErrCircuitOpen = errors.New("httpx: circuit open, provider is failing")

// ErrTooManyInFlight: more calls to the provider are in progress than
// max_concurrent allows and the context ended before a slot came free.
var ErrTooManyInFlight = errors.New("httpx: too many calls in flight to provider")

// ErrPrivateHost: deny_private_hosts is on and the provider's address
// resolved to a loopback, private, link-local, multicast or unspecified
// address; nothing was sent.
var ErrPrivateHost = errors.New("httpx: provider address is a private or local address")

// denyPrivateHosts is the dialer's Control hook under deny_private_hosts:
// it sees the resolved address of every connection, after DNS, so a public
// name that points into the cluster is refused like a literal 10.x.
func denyPrivateHosts(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("%w: %q", ErrPrivateHost, address)
	}
	ip := net.ParseIP(host)
	if ip == nil || isPrivateOrLocal(ip) {
		return fmt.Errorf("%w: %s", ErrPrivateHost, host)
	}
	return nil
}

// cgnat is 100.64.0.0/10 (RFC 6598), which net.IP.IsPrivate does not cover.
var cgnat = net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

func isPrivateOrLocal(ip net.IP) bool {
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() || cgnat.Contains(ip)
}

// guard is the RoundTripper between resty and otelhttp: a semaphore for
// max_concurrent and a circuit breaker. Every attempt (retries included)
// passes through it, so both apply to raw R() calls as well.
type guard struct {
	name string
	next http.RoundTripper
	sem  chan struct{}
	cb   *gobreaker.CircuitBreaker[*http.Response]
}

func newGuard(name string, p Provider, next http.RoundTripper) *guard {
	g := &guard{name: name, next: next}
	if n := p.maxConcurrent(); n > 0 {
		g.sem = make(chan struct{}, n)
	}
	if f := p.breakerFailures(); f > 0 {
		g.cb = gobreaker.NewCircuitBreaker[*http.Response](gobreaker.Settings{
			Name:         name,
			MaxRequests:  1, // half-open: one probe
			Timeout:      p.BreakerOpenFor.Or(defaultBreakerOpenFor),
			ReadyToTrip:  func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= uint32(f) },
			IsSuccessful: func(err error) bool { return err == nil },
			IsExcluded: func(err error) bool {
				var cc *callerCanceled
				return errors.As(err, &cc) || errors.Is(err, ErrPrivateHost) || errors.Is(err, ErrNoSigner)
			},
			OnStateChange: func(_ string, from, to gobreaker.State) {
				metricsx.HTTPClientBreakerState.WithLabelValues(name).Set(float64(to))
				rec := zlog.Warn
				if to == gobreaker.StateClosed {
					rec = zlog.Info
				}
				rec("provider circuit "+to.String(), zlog.Str("provider", name), zlog.Str("from", from.String()))
			},
		})
		metricsx.HTTPClientBreakerState.WithLabelValues(name).Set(0)
	}
	return g
}

// failedStatus carries a 5xx / 429 response through the breaker as a
// failure without losing the response: the caller still gets it.
type failedStatus struct{ resp *http.Response }

func (f *failedStatus) Error() string { return "status " + f.resp.Status }

// callerCanceled tags a failure where the caller's own context was already
// canceled (as opposed to http.Client.Timeout, which sets DeadlineExceeded or
// closes req.Cancel without setting context.Canceled on req.Context()).
type callerCanceled struct{ err error }

func (c *callerCanceled) Error() string { return c.err.Error() }
func (c *callerCanceled) Unwrap() error { return c.err }

func (g *guard) RoundTrip(req *http.Request) (*http.Response, error) {
	if g.sem != nil {
		select {
		case g.sem <- struct{}{}:
			defer func() { <-g.sem }()
		case <-req.Context().Done():
			metricsx.HTTPClientRejected.WithLabelValues(g.name, "in_flight").Inc()
			return nil, ErrTooManyInFlight
		}
	}
	if g.cb == nil {
		return g.next.RoundTrip(req)
	}
	resp, err := g.cb.Execute(func() (*http.Response, error) {
		resp, err := g.next.RoundTrip(req)
		if err != nil {
			if errors.Is(req.Context().Err(), context.Canceled) && !errors.Is(context.Cause(req.Context()), context.DeadlineExceeded) {
				return nil, &callerCanceled{err}
			}
			return nil, err
		}
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			return resp, &failedStatus{resp}
		}
		return resp, nil
	})
	var fe *failedStatus
	var cc *callerCanceled
	switch {
	case errors.As(err, &fe):
		return fe.resp, nil // the status is the caller's to see
	case errors.As(err, &cc):
		return nil, cc.err
	case errors.Is(err, gobreaker.ErrOpenState), errors.Is(err, gobreaker.ErrTooManyRequests):
		metricsx.HTTPClientRejected.WithLabelValues(g.name, "circuit_open").Inc()
		return nil, ErrCircuitOpen
	}
	return resp, err
}

// newTransport is the pooled transport under every provider: the Go
// defaults keep 2 idle connections per host, which for a vendor polled
// many times a second means a new TLS handshake for most calls.
func newTransport(p Provider) *http.Transport {
	proxy := http.ProxyFromEnvironment
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	if p.DenyPrivateHosts {
		proxy = nil
		dialer.Control = denyPrivateHosts
	}
	t := &http.Transport{
		Proxy:                 proxy,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	if p.Insecure {
		t.TLSClientConfig = insecureTLS()
	}
	return t
}

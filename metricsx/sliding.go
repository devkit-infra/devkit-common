package metricsx

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// SlidingLimitRejected counts requests refused by a sliding window limit.
	SlidingLimitRejected = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: "sliding_limit_rejected_total", Help: "Requests refused by redisx.SlidingLimiter because the limit was reached, by limiter name.",
	}, []string{"limiter"})
	// SlidingLimitDegraded counts decisions made while Redis was unavailable.
	SlidingLimitDegraded = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: "sliding_limit_degraded_total", Help: "Decisions of redisx.SlidingLimiter while Redis was unavailable, by limiter name and policy: fail-open, fail-closed.",
	}, []string{"limiter", "policy"})
)

const maxSlidingLimiterNames = 100

var slidingNames = struct {
	sync.Mutex
	seen map[string]struct{}
}{seen: make(map[string]struct{})}

func slidingName(name string) string {
	slidingNames.Lock()
	defer slidingNames.Unlock()
	if _, ok := slidingNames.seen[name]; ok {
		return name
	}
	if len(slidingNames.seen) >= maxSlidingLimiterNames {
		return "other"
	}
	slidingNames.seen[name] = struct{}{}
	return name
}

// RecordSlidingLimitRejected counts one request over the limit of the named
// limiter. name must be a fixed limiter name, never a user or resource id.
// After 100 distinct names, further names are recorded as "other".
func RecordSlidingLimitRejected(name string) {
	SlidingLimitRejected.WithLabelValues(slidingName(name)).Inc()
}

// RecordSlidingLimitDegraded counts one decision made without Redis.
func RecordSlidingLimitDegraded(name string, failOpen bool) {
	policy := "fail-closed"
	if failOpen {
		policy = "fail-open"
	}
	SlidingLimitDegraded.WithLabelValues(slidingName(name), policy).Inc()
}

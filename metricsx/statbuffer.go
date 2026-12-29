package metricsx

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// StatBufferFlushes counts statistics buffer flushes by result.
	StatBufferFlushes = promauto.With(Registry).NewCounterVec(prometheus.CounterOpts{
		Name: "stat_buffer_flush_total", Help: "Statistics buffer flushes by buffer name and status: success, error, skipped.",
	}, []string{"buffer", "status"})
	// StatBufferFlushDuration observes the duration of statistics buffer flushes.
	StatBufferFlushDuration = promauto.With(Registry).NewHistogramVec(prometheus.HistogramOpts{
		Name: "stat_buffer_flush_duration_seconds", Help: "Duration of statistics buffer flushes.",
		Buckets: prometheus.DefBuckets,
	}, []string{"buffer"})
	// StatBufferBatchSize observes the number of fields in extracted batches.
	StatBufferBatchSize = promauto.With(Registry).NewHistogramVec(prometheus.HistogramOpts{
		Name: "stat_buffer_batch_size", Help: "Number of fields in a statistics buffer batch.",
		Buckets: []float64{1, 5, 10, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
	}, []string{"buffer"})
)

const maxStatBufferNames = 100

var statBufferNames = struct {
	sync.Mutex
	seen map[string]struct{}
}{seen: make(map[string]struct{})}

func statBufferName(name string) string {
	statBufferNames.Lock()
	defer statBufferNames.Unlock()
	if _, ok := statBufferNames.seen[name]; ok {
		return name
	}
	if len(statBufferNames.seen) >= maxStatBufferNames {
		return "other"
	}
	statBufferNames.seen[name] = struct{}{}
	return name
}

// RecordStatBufferFlush records one flush. name is the configured buffer
// name; after 100 distinct names further names are recorded as "other".
func RecordStatBufferFlush(name, status string, d time.Duration) {
	name = statBufferName(name)
	StatBufferFlushes.WithLabelValues(name, status).Inc()
	if status != "skipped" {
		StatBufferFlushDuration.WithLabelValues(name).Observe(d.Seconds())
	}
}

// RecordStatBufferBatch records the number of fields of one batch.
func RecordStatBufferBatch(name string, fields int) {
	StatBufferBatchSize.WithLabelValues(statBufferName(name)).Observe(float64(fields))
}

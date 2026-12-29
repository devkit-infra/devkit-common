package redisx

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/zlog/zlogtest"
)

type blockingScripter struct {
	redis.Scripter
	cancel context.CancelFunc
}

func (s blockingScripter) wait(ctx context.Context) *redis.Cmd {
	if s.cancel != nil {
		s.cancel()
	}
	<-ctx.Done()
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(ctx.Err())
	return cmd
}

func (s blockingScripter) Eval(ctx context.Context, _ string, _ []string, _ ...interface{}) *redis.Cmd {
	return s.wait(ctx)
}

func (s blockingScripter) EvalSha(ctx context.Context, _ string, _ []string, _ ...interface{}) *redis.Cmd {
	return s.wait(ctx)
}

func TestSlidingLimiterParentContextEnds(t *testing.T) {
	zlogtest.Discard(t)
	for _, policy := range []LimitFailurePolicy{FailClosed, FailOpen} {
		for _, mode := range []string{"deadline", "cancel", "limiter timeout"} {
			name := "test-parent-" + string(policy) + "-" + mode[:1]
			t.Run(string(policy)+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				s := blockingScripter{}
				opts := SlidingLimiterOptions{Name: name, FailurePolicy: policy, Timeout: 2 * time.Second}
				switch mode {
				case "deadline":
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, 30*time.Millisecond)
					defer stop()
				case "cancel":
					s.cancel = cancel
				case "limiter timeout":
					opts.Timeout = 30 * time.Millisecond
				}
				l := newTestSliding(t, s, opts)
				label := "fail-closed"
				if policy == FailOpen {
					label = "fail-open"
				}
				metric := metricsx.SlidingLimitDegraded.WithLabelValues(name, label)
				before := testutil.ToFloat64(metric)
				res, err := l.Allow(ctx, "user")
				got := testutil.ToFloat64(metric) - before
				if mode == "limiter timeout" {
					if !res.Degraded || got != 1 {
						t.Fatalf("limiter timeout: %+v, %v, metric %v", res, err, got)
					}
					return
				}
				want := context.DeadlineExceeded
				if mode == "cancel" {
					want = context.Canceled
				}
				if !errors.Is(err, want) || res.Allowed || res.Degraded || got != 0 {
					t.Fatalf("result %+v, err %v, degraded metric %v; want %v", res, err, got, want)
				}
			})
		}
	}
}

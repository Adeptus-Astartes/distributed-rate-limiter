package resilience_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sony/gobreaker/v2"
	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

var (
	errRedisDown = errors.New("redis down")
	perMinute    = limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 3, Period: time.Minute}
)

type fakeBackend struct {
	calls  atomic.Int64
	failed atomic.Bool
	result limiter.Result
	err    error
}

func (f *fakeBackend) Allow(ctx context.Context, key string, limit limiter.Limit) (limiter.Result, error) {
	return f.AllowN(ctx, key, limit, 1)
}

func (f *fakeBackend) AllowN(ctx context.Context, _ string, limit limiter.Limit, n int64) (limiter.Result, error) {
	f.calls.Add(1)
	switch {
	case f.err != nil:
		return limiter.Result{}, f.err
	case f.failed.Load():
		return limiter.Result{}, errRedisDown
	}
	if err := limit.Validate(); err != nil {
		return limiter.Result{}, err
	}
	if f.result.Limit == 0 {
		return limiter.Result{Allowed: true, Limit: limit.Capacity(), Remaining: limit.Capacity() - n}, nil
	}
	return f.result, ctx.Err()
}

func TestAllowN_PassesThroughBackendResult(t *testing.T) {
	backend := &fakeBackend{}
	l := resilience.New(backend)

	res, err := l.AllowN(t.Context(), "k", perMinute, 1, resilience.FailClosed)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, int64(2), res.Remaining)
	require.Equal(t, int64(1), backend.calls.Load())
}

func TestAllowN_DenyCacheShortCircuitsBackend(t *testing.T) {
	backend := &fakeBackend{result: limiter.Result{Limit: 3, ResetAfter: 30 * time.Second, RetryAfter: 30 * time.Second}}
	l := resilience.New(backend)

	for i := range 5 {
		res, err := l.AllowN(t.Context(), "k", perMinute, 1, resilience.FailOpen)
		require.NoError(t, err)
		require.False(t, res.Allowed)
		want := resilience.SourceDenyCache
		if i == 0 {
			want = resilience.SourceBackend
		}
		require.Equal(t, want, res.Source)
		require.Positive(t, res.RetryAfter)
		require.LessOrEqual(t, res.RetryAfter, 30*time.Second)
	}
	require.Equal(t, int64(1), backend.calls.Load())

	_, err := l.AllowN(t.Context(), "other", perMinute, 1, resilience.FailOpen)
	require.NoError(t, err)
	require.Equal(t, int64(2), backend.calls.Load(), "other keys still reach the backend")
}

func TestAllowN_FailurePolicies(t *testing.T) {
	cases := map[resilience.Policy]func(t *testing.T, results []limiter.Result){
		resilience.FailOpen: func(t *testing.T, results []limiter.Result) {
			for _, res := range results {
				require.True(t, res.Allowed)
			}
		},
		resilience.FailClosed: func(t *testing.T, results []limiter.Result) {
			for _, res := range results {
				require.False(t, res.Allowed)
				require.Positive(t, res.RetryAfter)
			}
		},
		resilience.FailLocal: func(t *testing.T, results []limiter.Result) {
			for i, res := range results {
				require.Equal(t, i < 3, res.Allowed, "request %d", i)
			}
			require.Positive(t, results[3].RetryAfter)
		},
	}

	for policy, verify := range cases {
		t.Run(string(policy), func(t *testing.T) {
			l := resilience.New(&fakeBackend{err: errRedisDown})
			results := make([]limiter.Result, 5)
			for i := range results {
				res, err := l.AllowN(t.Context(), "k", perMinute, 1, policy)
				require.NoError(t, err)
				require.Equal(t, resilience.SourceFallback, res.Source)
				results[i] = res.Result
			}
			verify(t, results)
		})
	}
}

func TestAllowN_BreakerOpensAndRecovers(t *testing.T) {
	backend := &fakeBackend{}
	backend.failed.Store(true)
	l := resilience.New(backend, resilience.WithBreaker(3, 100*time.Millisecond))

	for range 10 {
		_, err := l.AllowN(t.Context(), "k", perMinute, 1, resilience.FailOpen)
		require.NoError(t, err)
	}
	require.Equal(t, int64(3), backend.calls.Load(), "an open breaker stops calling the backend")
	require.Equal(t, gobreaker.StateOpen, l.BreakerState())

	backend.failed.Store(false)
	time.Sleep(150 * time.Millisecond)

	for range 3 {
		res, err := l.AllowN(t.Context(), "k", perMinute, 1, resilience.FailClosed)
		require.NoError(t, err)
		require.True(t, res.Allowed)
	}
	require.Equal(t, int64(6), backend.calls.Load(), "a closed breaker calls the backend again")
	require.Equal(t, gobreaker.StateClosed, l.BreakerState())
}

func TestAllowN_InvalidLimitIsReturnedAndNotCounted(t *testing.T) {
	backend := &fakeBackend{}
	l := resilience.New(backend, resilience.WithBreaker(1, time.Minute))

	for range 3 {
		_, err := l.AllowN(t.Context(), "k", limiter.Limit{Algorithm: limiter.GCRA}, 1, resilience.FailOpen)
		require.ErrorIs(t, err, limiter.ErrInvalidLimit)
	}

	res, err := l.AllowN(t.Context(), "k", perMinute, 1, resilience.FailClosed)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, int64(4), backend.calls.Load())
}

func TestAllowN_SlowBackendTimesOut(t *testing.T) {
	l := resilience.New(slowBackend{}, resilience.WithTimeout(20*time.Millisecond))

	start := time.Now()
	res, err := l.AllowN(t.Context(), "k", perMinute, 1, resilience.FailOpen)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Less(t, time.Since(start), time.Second)
}

type slowBackend struct{}

func (s slowBackend) Allow(ctx context.Context, key string, limit limiter.Limit) (limiter.Result, error) {
	return s.AllowN(ctx, key, limit, 1)
}

func (slowBackend) AllowN(ctx context.Context, _ string, _ limiter.Limit, _ int64) (limiter.Result, error) {
	select {
	case <-ctx.Done():
		return limiter.Result{}, ctx.Err()
	case <-time.After(5 * time.Second):
		return limiter.Result{Allowed: true}, nil
	}
}

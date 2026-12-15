package limiter_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redistest"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

func newLimiter(t *testing.T) *limiter.RedisLimiter {
	t.Helper()
	l, err := limiter.NewRedis(t.Context(), redistest.Client(t))
	require.NoError(t, err)
	return l
}

func TestFixedWindow_AllowsUpToLimitThenDenies(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 3, Period: time.Minute}

	for want := int64(2); want >= 0; want-- {
		res, err := l.Allow(t.Context(), "user:1", limit)
		require.NoError(t, err)
		require.True(t, res.Allowed)
		require.Equal(t, want, res.Remaining)
		require.Zero(t, res.RetryAfter)
		require.Equal(t, int64(3), res.Limit)
	}

	res, err := l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Zero(t, res.Remaining)
	require.Positive(t, res.RetryAfter)
	require.LessOrEqual(t, res.RetryAfter, time.Minute)
}

func TestFixedWindow_ResetsAfterPeriod(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: 200 * time.Millisecond}

	res, err := l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed)

	time.Sleep(res.RetryAfter + 50*time.Millisecond)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func TestFixedWindow_AllowNDoesNotConsumeWhenDenied(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 10, Period: time.Minute}

	res, err := l.AllowN(t.Context(), "user:1", limit, 7)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Equal(t, int64(3), res.Remaining)

	res, err = l.AllowN(t.Context(), "user:1", limit, 5)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, int64(3), res.Remaining)

	res, err = l.AllowN(t.Context(), "user:1", limit, 3)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Zero(t, res.Remaining)
}

func TestFixedWindow_KeysAreIndependent(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Minute}

	for _, key := range []string{"user:1", "user:2"} {
		res, err := l.Allow(t.Context(), key, limit)
		require.NoError(t, err)
		require.True(t, res.Allowed, key)
	}
}

func TestFixedWindow_ExactUnderConcurrency(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 100, Period: time.Minute}

	const workers, perWorker = 20, 20
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range perWorker {
				res, err := l.Allow(t.Context(), "hot", limit)
				if err != nil {
					t.Error(err)
					return
				}
				if res.Allowed {
					allowed.Add(1)
				}
			}
		})
	}
	wg.Wait()

	require.Equal(t, limit.Rate, allowed.Load())
}

func TestRedisLimiter_ReloadsFunctionsAfterFlush(t *testing.T) {
	client := redistest.Client(t)
	l, err := limiter.NewRedis(t.Context(), client)
	require.NoError(t, err)

	require.NoError(t, client.Do(t.Context(), client.B().FunctionFlush().Build()).Error())

	res, err := l.Allow(t.Context(), "user:1",
		limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Minute})
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func TestRedisLimiter_UsesHashTaggedKeys(t *testing.T) {
	client := redistest.Client(t)
	l, err := limiter.NewRedis(t.Context(), client, limiter.WithKeyPrefix("test:"))
	require.NoError(t, err)

	_, err = l.Allow(t.Context(), "user:1",
		limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Minute})
	require.NoError(t, err)

	exists, err := client.Do(t.Context(), client.B().Exists().Key("test:{user:1}").Build()).AsInt64()
	require.NoError(t, err)
	require.Equal(t, int64(1), exists)
}

func TestRedisLimiter_RejectsInvalidLimits(t *testing.T) {
	l := newLimiter(t)
	cases := map[string]struct {
		limit limiter.Limit
		n     int64
	}{
		"zero rate":    {limiter.Limit{Algorithm: limiter.FixedWindow, Period: time.Second}, 1},
		"tiny period":  {limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Microsecond}, 1},
		"zero n":       {limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Second}, 0},
		"n over rate":  {limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Second}, 2},
		"unknown algo": {limiter.Limit{Algorithm: "nope", Rate: 1, Period: time.Second}, 1},
		"missing algo": {limiter.Limit{Rate: 1, Period: time.Second}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := l.AllowN(t.Context(), "k", tc.limit, tc.n)
			require.ErrorIs(t, err, limiter.ErrInvalidLimit)
		})
	}
}

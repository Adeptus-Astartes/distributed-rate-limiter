package limiter_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/rueidis"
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

var allAlgorithms = []limiter.Algorithm{
	limiter.FixedWindow,
	limiter.TokenBucket,
	limiter.GCRA,
	limiter.SlidingWindowCounter,
	limiter.SlidingWindowLog,
}

func forEachAlgorithm(t *testing.T, fn func(t *testing.T, l *limiter.RedisLimiter, algo limiter.Algorithm)) {
	t.Helper()
	l := newLimiter(t)
	for _, algo := range allAlgorithms {
		t.Run(string(algo), func(t *testing.T) { fn(t, l, algo) })
	}
}

func TestAllowsUpToLimitThenDenies(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, l *limiter.RedisLimiter, algo limiter.Algorithm) {
		limit := limiter.Limit{Algorithm: algo, Rate: 3, Period: time.Minute}
		key := string(algo) + ":user:1"

		for want := int64(2); want >= 0; want-- {
			res, err := l.Allow(t.Context(), key, limit)
			require.NoError(t, err)
			require.True(t, res.Allowed)
			require.Equal(t, want, res.Remaining)
			require.Zero(t, res.RetryAfter)
			require.Equal(t, int64(3), res.Limit)
		}

		res, err := l.Allow(t.Context(), key, limit)
		require.NoError(t, err)
		require.False(t, res.Allowed)
		require.Zero(t, res.Remaining)
		require.Positive(t, res.RetryAfter)
		require.LessOrEqual(t, res.RetryAfter, 2*time.Minute)
	})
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

func TestAllowNDoesNotConsumeWhenDenied(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, l *limiter.RedisLimiter, algo limiter.Algorithm) {
		limit := limiter.Limit{Algorithm: algo, Rate: 10, Period: time.Minute}
		key := string(algo) + ":user:1"

		res, err := l.AllowN(t.Context(), key, limit, 7)
		require.NoError(t, err)
		require.True(t, res.Allowed)
		require.Equal(t, int64(3), res.Remaining)

		res, err = l.AllowN(t.Context(), key, limit, 5)
		require.NoError(t, err)
		require.False(t, res.Allowed)
		require.Equal(t, int64(3), res.Remaining)

		res, err = l.AllowN(t.Context(), key, limit, 3)
		require.NoError(t, err)
		require.True(t, res.Allowed)
		require.Zero(t, res.Remaining)
	})
}

func TestKeysAreIndependent(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, l *limiter.RedisLimiter, algo limiter.Algorithm) {
		limit := limiter.Limit{Algorithm: algo, Rate: 1, Period: time.Minute}

		for _, key := range []string{"user:1", "user:2"} {
			res, err := l.Allow(t.Context(), string(algo)+":"+key, limit)
			require.NoError(t, err)
			require.True(t, res.Allowed, key)
		}
	})
}

func TestExactUnderConcurrency(t *testing.T) {
	forEachAlgorithm(t, func(t *testing.T, l *limiter.RedisLimiter, algo limiter.Algorithm) {
		requireExactUnderConcurrency(t, l, algo, string(algo)+":hot")
	})
}

func requireExactUnderConcurrency(t *testing.T, l *limiter.RedisLimiter, algo limiter.Algorithm, key string) {
	t.Helper()
	limit := limiter.Limit{Algorithm: algo, Rate: 100, Period: time.Hour}

	const workers, perWorker = 20, 20
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range perWorker {
				res, err := l.Allow(t.Context(), key, limit)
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

func TestTokenBucket_RefillsOverTime(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.TokenBucket, Rate: 10, Period: time.Second}

	res, err := l.AllowN(t.Context(), "user:1", limit, 10)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.InDelta(t, 100*time.Millisecond, res.RetryAfter, float64(20*time.Millisecond))

	time.Sleep(res.RetryAfter + 20*time.Millisecond)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	require.Zero(t, res.Remaining)
}

func TestBurstAboveRate(t *testing.T) {
	for _, algo := range []limiter.Algorithm{limiter.TokenBucket, limiter.GCRA} {
		t.Run(string(algo), func(t *testing.T) {
			l := newLimiter(t)
			limit := limiter.Limit{Algorithm: algo, Rate: 1, Period: time.Minute, Burst: 5}

			res, err := l.AllowN(t.Context(), "user:1", limit, 5)
			require.NoError(t, err)
			require.True(t, res.Allowed)
			require.Equal(t, int64(5), res.Limit)

			res, err = l.Allow(t.Context(), "user:1", limit)
			require.NoError(t, err)
			require.False(t, res.Allowed)
		})
	}
}

func TestGCRA_SpacesRequestsEvenly(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.GCRA, Rate: 5, Period: 500 * time.Millisecond, Burst: 1}

	res, err := l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.InDelta(t, 100*time.Millisecond, res.RetryAfter, float64(20*time.Millisecond))

	time.Sleep(res.RetryAfter + 10*time.Millisecond)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func TestSlidingWindowLog_FreesSlotsAsEntriesAge(t *testing.T) {
	l := newLimiter(t)
	limit := limiter.Limit{Algorithm: limiter.SlidingWindowLog, Rate: 2, Period: 300 * time.Millisecond}

	res, err := l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	time.Sleep(100 * time.Millisecond)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.InDelta(t, 200*time.Millisecond, res.RetryAfter, float64(30*time.Millisecond))

	time.Sleep(res.RetryAfter + 10*time.Millisecond)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.InDelta(t, 90*time.Millisecond, res.RetryAfter, float64(30*time.Millisecond))
}

func TestSlidingWindowCounter_WeightsPreviousWindow(t *testing.T) {
	client := redistest.Client(t)
	l, err := limiter.NewRedis(t.Context(), client)
	require.NoError(t, err)

	const period = 400 * time.Millisecond
	limit := limiter.Limit{Algorithm: limiter.SlidingWindowCounter, Rate: 4, Period: period}
	sleepUntilWindowStart(t, client, period)

	res, err := l.AllowN(t.Context(), "user:1", limit, 4)
	require.NoError(t, err)
	require.True(t, res.Allowed)

	time.Sleep(period)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.False(t, res.Allowed, "previous window still weighs ~100% at the start of the next one")
	require.InDelta(t, 90*time.Millisecond, res.RetryAfter, float64(30*time.Millisecond))

	time.Sleep(res.RetryAfter + 10*time.Millisecond)

	res, err = l.Allow(t.Context(), "user:1", limit)
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func sleepUntilWindowStart(t *testing.T, client rueidis.Client, period time.Duration) {
	t.Helper()
	parts, err := client.Do(t.Context(), client.B().Time().Build()).AsStrSlice()
	require.NoError(t, err)
	sec, err := strconv.ParseInt(parts[0], 10, 64)
	require.NoError(t, err)
	usec, err := strconv.ParseInt(parts[1], 10, 64)
	require.NoError(t, err)

	now := time.Duration(sec)*time.Second + time.Duration(usec)*time.Microsecond
	time.Sleep(period - now%period + 5*time.Millisecond)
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
		"zero rate":      {limiter.Limit{Algorithm: limiter.FixedWindow, Period: time.Second}, 1},
		"tiny period":    {limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Microsecond}, 1},
		"zero n":         {limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Second}, 0},
		"n over rate":    {limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Second}, 2},
		"n over burst":   {limiter.Limit{Algorithm: limiter.TokenBucket, Rate: 10, Period: time.Second, Burst: 2}, 3},
		"negative burst": {limiter.Limit{Algorithm: limiter.GCRA, Rate: 1, Period: time.Second, Burst: -1}, 1},
		"unknown algo":   {limiter.Limit{Algorithm: "nope", Rate: 1, Period: time.Second}, 1},
		"missing algo":   {limiter.Limit{Rate: 1, Period: time.Second}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := l.AllowN(t.Context(), "k", tc.limit, tc.n)
			require.ErrorIs(t, err, limiter.ErrInvalidLimit)
		})
	}
}

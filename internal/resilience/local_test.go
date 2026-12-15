package resilience_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

func TestLocal_AllowsCapacityThenDenies(t *testing.T) {
	local := resilience.NewLocal(100, time.Minute, 1)
	limit := limiter.Limit{Algorithm: limiter.GCRA, Rate: 60, Period: time.Minute, Burst: 5}

	for want := int64(4); want >= 0; want-- {
		res := local.AllowN("k", limit, 1)
		require.True(t, res.Allowed)
		require.Equal(t, int64(5), res.Limit)
		require.Equal(t, want, res.Remaining)
	}

	res := local.AllowN("k", limit, 1)
	require.False(t, res.Allowed)
	require.InDelta(t, time.Second, res.RetryAfter, float64(50*time.Millisecond))
}

func TestLocal_ShareScalesLimit(t *testing.T) {
	local := resilience.NewLocal(100, time.Minute, 0.5)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 10, Period: time.Minute}

	allowed := 0
	for range 10 {
		if local.AllowN("k", limit, 1).Allowed {
			allowed++
		}
	}
	require.Equal(t, 5, allowed)
}

func TestLocal_LimitChangeResetsBucket(t *testing.T) {
	local := resilience.NewLocal(100, time.Minute, 1)
	small := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 1, Period: time.Minute}

	require.True(t, local.AllowN("k", small, 1).Allowed)
	require.False(t, local.AllowN("k", small, 1).Allowed)

	bigger := small
	bigger.Rate = 2
	require.True(t, local.AllowN("k", bigger, 1).Allowed)
}

func TestLocal_HitsAboveSharedCapacityAreDenied(t *testing.T) {
	local := resilience.NewLocal(100, time.Minute, 0.1)
	limit := limiter.Limit{Algorithm: limiter.FixedWindow, Rate: 10, Period: time.Minute}

	res := local.AllowN("k", limit, 5)
	require.False(t, res.Allowed)
	require.Equal(t, time.Minute, res.RetryAfter)
}

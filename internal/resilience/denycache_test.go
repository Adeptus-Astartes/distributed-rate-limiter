package resilience_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

func TestDenyCache(t *testing.T) {
	now := time.Now()
	denied := limiter.Result{Limit: 3, Remaining: 1, ResetAfter: 20 * time.Second, RetryAfter: 10 * time.Second}

	newCache := func() *resilience.DenyCache {
		c := resilience.NewDenyCache(100, time.Minute)
		c.Put("k", perMinute, 2, denied, now)
		return c
	}

	t.Run("serves the denial with elapsed time subtracted", func(t *testing.T) {
		res, ok := newCache().Get("k", perMinute, 2, now.Add(4*time.Second))
		require.True(t, ok)
		require.False(t, res.Allowed)
		require.Equal(t, int64(1), res.Remaining)
		require.Equal(t, 6*time.Second, res.RetryAfter)
		require.Equal(t, 16*time.Second, res.ResetAfter)
	})

	t.Run("serves larger requests", func(t *testing.T) {
		_, ok := newCache().Get("k", perMinute, 3, now)
		require.True(t, ok)
	})

	t.Run("misses smaller requests that may fit", func(t *testing.T) {
		_, ok := newCache().Get("k", perMinute, 1, now)
		require.False(t, ok)
	})

	t.Run("misses after retry after", func(t *testing.T) {
		_, ok := newCache().Get("k", perMinute, 2, now.Add(10*time.Second))
		require.False(t, ok)
	})

	t.Run("misses when the limit changed", func(t *testing.T) {
		changed := perMinute
		changed.Rate++
		_, ok := newCache().Get("k", changed, 2, now)
		require.False(t, ok)
	})

	t.Run("ignores allowed results", func(t *testing.T) {
		c := resilience.NewDenyCache(100, time.Minute)
		c.Put("k", perMinute, 1, limiter.Result{Allowed: true}, now)
		_, ok := c.Get("k", perMinute, 1, now)
		require.False(t, ok)
	})
}

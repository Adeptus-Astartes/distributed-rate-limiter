package limiter_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redistest"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

func TestCluster(t *testing.T) {
	client, addrs := redistest.ClusterClient(t)
	require.Equal(t, rueidis.ClientModeCluster, client.Mode())

	l, err := limiter.NewRedis(t.Context(), client)
	require.NoError(t, err)

	t.Run("functions replicated to every node", func(t *testing.T) {
		require.Len(t, addrs, redistest.ClusterNodes)
		for _, addr := range addrs {
			node := redistest.NodeClient(t, addr)
			require.Eventually(t, func() bool {
				libs, err := node.Do(t.Context(), node.B().FunctionList().Libraryname("ratelimit").Build()).ToArray()
				return err == nil && len(libs) == 1
			}, 5*time.Second, 50*time.Millisecond, addr)
		}
	})

	t.Run("limits keys spread across shards", func(t *testing.T) {
		for _, algo := range allAlgorithms {
			limit := limiter.Limit{Algorithm: algo, Rate: 2, Period: time.Minute}
			for i := range 30 {
				key := fmt.Sprintf("%s:user:%d", algo, i)
				for attempt := range 3 {
					res, err := l.Allow(t.Context(), key, limit)
					require.NoError(t, err)
					require.Equal(t, attempt < 2, res.Allowed, key)
				}
			}
		}

		shardsWithKeys := 0
		for _, node := range primaries(t, client) {
			size, err := node.Do(t.Context(), node.B().Dbsize().Build()).AsInt64()
			require.NoError(t, err)
			if size > 0 {
				shardsWithKeys++
			}
		}
		require.Equal(t, redistest.ClusterNodes/2, shardsWithKeys)
	})

	t.Run("exact under concurrency", func(t *testing.T) {
		for _, algo := range allAlgorithms {
			t.Run(string(algo), func(t *testing.T) {
				requireExactUnderConcurrency(t, l, algo, string(algo)+":cluster-hot")
			})
		}
	})

	t.Run("reloads functions after flush on all primaries", func(t *testing.T) {
		for _, node := range primaries(t, client) {
			require.NoError(t, node.Do(t.Context(), node.B().FunctionFlush().Build()).Error())
		}

		limit := limiter.Limit{Algorithm: limiter.GCRA, Rate: 1, Period: time.Minute}
		for i := range 30 {
			res, err := l.Allow(t.Context(), fmt.Sprintf("reload:%d", i), limit)
			require.NoError(t, err)
			require.True(t, res.Allowed)
		}
	})
}

func primaries(t *testing.T, client rueidis.Client) []rueidis.Client {
	t.Helper()
	var out []rueidis.Client
	for _, node := range client.Nodes() {
		role, err := node.Do(t.Context(), node.B().Role().Build()).ToArray()
		require.NoError(t, err)
		name, err := role[0].ToString()
		require.NoError(t, err)
		if name == "master" {
			out = append(out, node)
		}
	}
	require.Len(t, out, redistest.ClusterNodes/2)
	return out
}

// Package redistest starts disposable Redis containers for tests.
package redistest

import (
	"strings"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redisx"
)

// Image is the Redis image used in tests.
const Image = "redis:8-alpine"

// Start runs a Redis container for the duration of t and returns host:port.
// The test is skipped when no container runtime is available.
func Start(t *testing.T) string {
	t.Helper()
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctr, err := tcredis.Run(t.Context(), Image)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)

	uri, err := ctr.ConnectionString(t.Context())
	require.NoError(t, err)
	return strings.TrimPrefix(uri, "redis://")
}

// Client starts Redis and returns a connected client closed at test end.
func Client(t *testing.T) rueidis.Client {
	t.Helper()
	client, err := redisx.New(t.Context(), redisx.Config{
		Addrs:       []string{Start(t)},
		DialTimeout: 2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

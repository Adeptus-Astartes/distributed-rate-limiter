package redisx_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redisx"
)

const redisImage = "redis:8-alpine"

func startRedis(t *testing.T) string {
	t.Helper()
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctr, err := tcredis.Run(t.Context(), redisImage)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)

	uri, err := ctr.ConnectionString(t.Context())
	require.NoError(t, err)
	return strings.TrimPrefix(uri, "redis://")
}

func TestNew_PingsRedis(t *testing.T) {
	addr := startRedis(t)

	client, err := redisx.New(t.Context(), redisx.Config{
		Addrs:       []string{addr},
		DialTimeout: 2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, redisx.Ping(t.Context(), client))

	ctx := t.Context()
	require.NoError(t, client.Do(ctx, client.B().Set().Key("k").Value("v").Build()).Error())
	got, err := client.Do(ctx, client.B().Get().Key("k").Build()).ToString()
	require.NoError(t, err)
	require.Equal(t, "v", got)
}

func TestNew_RequiresAddress(t *testing.T) {
	_, err := redisx.New(context.Background(), redisx.Config{})
	require.Error(t, err)
}

func TestNew_FailsWhenUnreachable(t *testing.T) {
	_, err := redisx.New(t.Context(), redisx.Config{
		Addrs:       []string{"127.0.0.1:1"},
		DialTimeout: 200 * time.Millisecond,
	})
	require.Error(t, err)
}

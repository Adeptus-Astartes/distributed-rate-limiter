package redisx_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redistest"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redisx"
)

func TestNew_PingsRedis(t *testing.T) {
	addr := redistest.Start(t)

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

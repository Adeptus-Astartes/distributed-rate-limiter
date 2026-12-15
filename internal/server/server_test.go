package server_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	ratelimiterv1 "github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/gen/ratelimiter/v1/ratelimiterv1connect"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/config"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/redistest"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/resilience"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/internal/server"
	"github.com/Adeptus-Astartes/distributed-rate-limiter/pkg/limiter"
)

const testRules = `
domain: api
rules:
  - name: per-user
    descriptors: {user_id: "*"}
    algorithm: fixed_window
    rate: 2
    period: 1m
`

type staticRules struct{ cfg *config.Config }

func (s staticRules) Current() *config.Config { return s.cfg }

func startServer(t *testing.T) string {
	t.Helper()
	cfg, err := config.Parse([]byte(testRules))
	require.NoError(t, err)
	lim, err := limiter.NewRedis(t.Context(), redistest.Client(t))
	require.NoError(t, err)

	rateLimitServer, err := server.New(staticRules{cfg}, resilience.New(lim))
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(rateLimitServer.Handler())
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

func h2cClient() *http.Client {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{Protocols: protocols}}
}

func check(t *testing.T, client ratelimiterv1connect.RateLimitServiceClient, descriptor map[string]string, hits int64) (*connect.Response[ratelimiterv1.CheckResponse], error) {
	t.Helper()
	return client.Check(t.Context(), connect.NewRequest(&ratelimiterv1.CheckRequest{Entries: descriptor, Hits: hits}))
}

func TestCheck_ConnectProtocol_AllowsThenDenies(t *testing.T) {
	client := ratelimiterv1connect.NewRateLimitServiceClient(http.DefaultClient, startServer(t))
	user := map[string]string{"user_id": "42"}

	for want := int64(1); want >= 0; want-- {
		resp, err := check(t, client, user, 0)
		require.NoError(t, err)
		require.True(t, resp.Msg.GetAllowed())
		require.Equal(t, "per-user", resp.Msg.GetRule())
		require.Equal(t, want, resp.Msg.GetRemaining())
		require.Empty(t, resp.Header().Get("Retry-After"))
	}

	resp, err := check(t, client, user, 0)
	require.NoError(t, err)
	require.False(t, resp.Msg.GetAllowed())
	require.Positive(t, resp.Msg.GetRetryAfter().AsDuration())

	h := resp.Header()
	require.Equal(t, "2", h.Get("X-RateLimit-Limit"))
	require.Equal(t, "0", h.Get("X-RateLimit-Remaining"))
	require.NotEmpty(t, h.Get("X-RateLimit-Reset"))
	require.NotEmpty(t, h.Get("Retry-After"))
	require.Equal(t, `"per-user";q=2;w=60`, h.Get("RateLimit-Policy"))
	require.True(t, strings.HasPrefix(h.Get("RateLimit"), `"per-user";r=0;t=`), h.Get("RateLimit"))
}

func TestCheck_GRPCProtocol(t *testing.T) {
	client := ratelimiterv1connect.NewRateLimitServiceClient(h2cClient(), startServer(t), connect.WithGRPC())

	resp, err := check(t, client, map[string]string{"user_id": "42"}, 2)
	require.NoError(t, err)
	require.True(t, resp.Msg.GetAllowed())
	require.Zero(t, resp.Msg.GetRemaining())
	require.Equal(t, "2", resp.Header().Get("X-RateLimit-Limit"))
}

func TestCheck_PlainJSONOverHTTP(t *testing.T) {
	url := startServer(t) + ratelimiterv1connect.RateLimitServiceCheckProcedure
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url,
		strings.NewReader(`{"entries":{"user_id":"7"}}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "1", resp.Header.Get("X-RateLimit-Remaining"))

	var body map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, true, body["allowed"])
	require.Equal(t, "per-user", body["rule"])
	require.Equal(t, "60s", body["resetAfter"])
}

func TestCheck_NoMatchingRuleIsAllowed(t *testing.T) {
	client := ratelimiterv1connect.NewRateLimitServiceClient(http.DefaultClient, startServer(t))

	resp, err := check(t, client, map[string]string{"api_key": "abc"}, 0)
	require.NoError(t, err)
	require.True(t, resp.Msg.GetAllowed())
	require.Empty(t, resp.Msg.GetRule())
	require.Empty(t, resp.Header().Get("X-RateLimit-Limit"))
}

func TestCheck_InvalidArguments(t *testing.T) {
	client := ratelimiterv1connect.NewRateLimitServiceClient(http.DefaultClient, startServer(t))

	cases := map[string]struct {
		descriptor map[string]string
		hits       int64
	}{
		"empty descriptor":   {nil, 1},
		"negative hits":      {map[string]string{"user_id": "1"}, -1},
		"hits over capacity": {map[string]string{"user_id": "1"}, 3},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := check(t, client, tc.descriptor, tc.hits)
			require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
		})
	}
}

func TestServe_ShutsDownGracefully(t *testing.T) {
	cfg, err := config.Parse([]byte(testRules))
	require.NoError(t, err)
	lim, err := limiter.NewRedis(t.Context(), redistest.Client(t))
	require.NoError(t, err)

	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv, err := server.New(staticRules{cfg}, resilience.New(lim))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()

	client := ratelimiterv1connect.NewRateLimitServiceClient(http.DefaultClient, "http://"+ln.Addr().String())
	require.Eventually(t, func() bool {
		_, err := check(t, client, map[string]string{"user_id": "1"}, 0)
		return err == nil
	}, 2*time.Second, 20*time.Millisecond)

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("server did not shut down")
	}
}

package server_test

import (
	"strings"
	"testing"

	ratelimitv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/common/ratelimit/v3"
	rlsv3 "github.com/envoyproxy/go-control-plane/envoy/service/ratelimit/v3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func envoyClient(t *testing.T) rlsv3.RateLimitServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(strings.TrimPrefix(startServer(t), "http://"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return rlsv3.NewRateLimitServiceClient(conn)
}

func descriptor(kv ...string) *ratelimitv3.RateLimitDescriptor {
	d := &ratelimitv3.RateLimitDescriptor{}
	for i := 0; i < len(kv); i += 2 {
		d.Entries = append(d.Entries, &ratelimitv3.RateLimitDescriptor_Entry{Key: kv[i], Value: kv[i+1]})
	}
	return d
}

func shouldRateLimit(t *testing.T, client rlsv3.RateLimitServiceClient, req *rlsv3.RateLimitRequest) *rlsv3.RateLimitResponse {
	t.Helper()
	resp, err := client.ShouldRateLimit(t.Context(), req)
	require.NoError(t, err)
	return resp
}

func TestShouldRateLimit_AllowsThenOverLimit(t *testing.T) {
	client := envoyClient(t)
	req := &rlsv3.RateLimitRequest{Domain: "api", Descriptors: []*ratelimitv3.RateLimitDescriptor{descriptor("user_id", "42")}}

	for _, want := range []uint32{1, 0} {
		resp := shouldRateLimit(t, client, req)
		require.Equal(t, rlsv3.RateLimitResponse_OK, resp.GetOverallCode())
		require.Len(t, resp.GetStatuses(), 1)

		status := resp.GetStatuses()[0]
		require.Equal(t, rlsv3.RateLimitResponse_OK, status.GetCode())
		require.Equal(t, want, status.GetLimitRemaining())
		require.Equal(t, "per-user", status.GetCurrentLimit().GetName())
		require.Equal(t, uint32(2), status.GetCurrentLimit().GetRequestsPerUnit())
		require.Equal(t, rlsv3.RateLimitResponse_RateLimit_MINUTE, status.GetCurrentLimit().GetUnit())
		require.Positive(t, status.GetDurationUntilReset().AsDuration())
		require.Empty(t, resp.GetResponseHeadersToAdd())
	}

	resp := shouldRateLimit(t, client, req)
	require.Equal(t, rlsv3.RateLimitResponse_OVER_LIMIT, resp.GetOverallCode())
	require.Equal(t, rlsv3.RateLimitResponse_OVER_LIMIT, resp.GetStatuses()[0].GetCode())
	require.Len(t, resp.GetResponseHeadersToAdd(), 1)
	require.Equal(t, "retry-after", resp.GetResponseHeadersToAdd()[0].GetKey())
	require.NotEqual(t, "0", resp.GetResponseHeadersToAdd()[0].GetValue())
}

func TestShouldRateLimit_AnyDescriptorOverLimitFailsRequest(t *testing.T) {
	client := envoyClient(t)
	req := &rlsv3.RateLimitRequest{
		Domain:      "api",
		Descriptors: []*ratelimitv3.RateLimitDescriptor{descriptor("user_id", "a"), descriptor("api_key", "x")},
		HitsAddend:  2,
	}

	resp := shouldRateLimit(t, client, req)
	require.Equal(t, rlsv3.RateLimitResponse_OK, resp.GetOverallCode())
	require.Len(t, resp.GetStatuses(), 2)
	require.Zero(t, resp.GetStatuses()[0].GetLimitRemaining())
	require.Nil(t, resp.GetStatuses()[1].GetCurrentLimit())

	resp = shouldRateLimit(t, client, req)
	require.Equal(t, rlsv3.RateLimitResponse_OVER_LIMIT, resp.GetOverallCode())
	require.Equal(t, rlsv3.RateLimitResponse_OVER_LIMIT, resp.GetStatuses()[0].GetCode())
	require.Equal(t, rlsv3.RateLimitResponse_OK, resp.GetStatuses()[1].GetCode())
}

func TestShouldRateLimit_DescriptorHitsAddendOverridesRequest(t *testing.T) {
	client := envoyClient(t)
	d := descriptor("user_id", "42")
	d.HitsAddend = wrapperspb.UInt64(2)

	resp := shouldRateLimit(t, client, &rlsv3.RateLimitRequest{
		Domain:      "api",
		Descriptors: []*ratelimitv3.RateLimitDescriptor{d},
		HitsAddend:  1,
	})
	require.Equal(t, rlsv3.RateLimitResponse_OK, resp.GetOverallCode())
	require.Zero(t, resp.GetStatuses()[0].GetLimitRemaining())
}

func TestShouldRateLimit_UnknownDomainIsNotLimited(t *testing.T) {
	client := envoyClient(t)
	req := &rlsv3.RateLimitRequest{Domain: "other", Descriptors: []*ratelimitv3.RateLimitDescriptor{descriptor("user_id", "42")}}

	for range 5 {
		resp := shouldRateLimit(t, client, req)
		require.Equal(t, rlsv3.RateLimitResponse_OK, resp.GetOverallCode())
		require.Nil(t, resp.GetStatuses()[0].GetCurrentLimit())
	}
}

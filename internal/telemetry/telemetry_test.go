package telemetry

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
)

func TestRedisCommandLatencyBuckets(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := newMeterProvider(reader, resource.Empty())
	defer func() { require.NoError(t, provider.Shutdown(t.Context())) }()

	// Reproduce the explicit 5 ms first boundary supplied by rueidisotel.
	h, err := provider.Meter("test").Float64Histogram("rueidis_command_duration_seconds",
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(0.005, 0.01))
	require.NoError(t, err)
	h.Record(t.Context(), 0.00015)
	h.Record(t.Context(), 0.0004)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))
	require.Len(t, data.ScopeMetrics, 1)
	metrics := data.ScopeMetrics[0].Metrics
	require.Len(t, metrics, 1)
	points := metrics[0].Data.(metricdata.Histogram[float64]).DataPoints
	require.Len(t, points, 1)
	require.Equal(t, []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}, points[0].Bounds)
	require.Equal(t, []uint64{0, 1, 1}, points[0].BucketCounts[:3])
}

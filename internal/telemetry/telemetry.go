// Package telemetry wires Atlas OTLP exports and canonical metric instruments.
package telemetry

import (
	"context"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	metricapi "go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const Scope = "github.com/radryc/atlas"

type Config struct {
	ServiceName string
	Endpoint    string
	Environment string
}

// Init configures OTLP gRPC exporters when an endpoint is configured. It
// returns a shutdown function that flushes pending telemetry.
func Init(ctx context.Context, cfg Config) (func(context.Context) error, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	}
	if endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	endpoint = strings.TrimPrefix(strings.TrimPrefix(endpoint, "http://"), "https://")
	insecure := !strings.HasPrefix(strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")), "https://")

	traceExp, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}
	metricExp, err := otlpmetricgrpc.New(ctx,
		otlpmetricgrpc.WithEndpoint(endpoint),
		otlpmetricgrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}
	_ = insecure
	name := strings.TrimSpace(cfg.ServiceName)
	if name == "" {
		name = strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	}
	if name == "" {
		name = "atlas"
	}
	attrs := []attribute.KeyValue{attribute.String("service.name", name)}
	if cfg.Environment != "" {
		attrs = append(attrs, attribute.String("deployment.environment", cfg.Environment))
	}
	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
		resource.WithAttributes(attrs...),
	)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExp),
		sdktrace.WithResource(res),
	)
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp, sdkmetric.WithInterval(15*time.Second))),
		sdkmetric.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)

	return func(shutdownCtx context.Context) error {
		err1 := tp.Shutdown(shutdownCtx)
		err2 := mp.Shutdown(shutdownCtx)
		if err1 != nil {
			return err1
		}
		return err2
	}, nil
}

func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}

// Metrics exposes Atlas's canonical metric instruments.
type Metrics struct {
	PoolHeadroomRatio    metricapi.Float64Gauge
	PoolHealthState      metricapi.Int64Gauge
	PlacementReplicas    metricapi.Int64Gauge
	PlacementWeight      metricapi.Float64Gauge
	SpilloverEvents      metricapi.Int64Counter
	GuardrailTrips       metricapi.Int64Counter
	EstimatedHourlySpend metricapi.Float64Gauge
	PoolRateStale        metricapi.Int64Gauge
	GatewayRequests      metricapi.Int64Counter
	GatewayTokens        metricapi.Int64Counter
	GatewayFailovers     metricapi.Int64Counter
}

func NewMetrics() (*Metrics, error) {
	m := otel.Meter(Scope)
	var err error
	mk := func() (*Metrics, error) {
		out := &Metrics{}
		out.PoolHeadroomRatio, err = m.Float64Gauge("atlas_pool_headroom_ratio")
		if err != nil {
			return nil, err
		}
		out.PoolHealthState, err = m.Int64Gauge("atlas_pool_health_state")
		if err != nil {
			return nil, err
		}
		out.PlacementReplicas, err = m.Int64Gauge("atlas_placement_replicas_target")
		if err != nil {
			return nil, err
		}
		out.PlacementWeight, err = m.Float64Gauge("atlas_placement_weight_ratio")
		if err != nil {
			return nil, err
		}
		out.SpilloverEvents, err = m.Int64Counter("atlas_spillover_events_total")
		if err != nil {
			return nil, err
		}
		out.GuardrailTrips, err = m.Int64Counter("atlas_guardrail_trips_total")
		if err != nil {
			return nil, err
		}
		out.EstimatedHourlySpend, err = m.Float64Gauge("atlas_estimated_hourly_spend_usd")
		if err != nil {
			return nil, err
		}
		out.PoolRateStale, err = m.Int64Gauge("atlas_pool_rate_stale")
		if err != nil {
			return nil, err
		}
		out.GatewayRequests, err = m.Int64Counter("atlas_gateway_requests_total")
		if err != nil {
			return nil, err
		}
		out.GatewayTokens, err = m.Int64Counter("atlas_gateway_tokens_total")
		if err != nil {
			return nil, err
		}
		out.GatewayFailovers, err = m.Int64Counter("atlas_gateway_failovers_total")
		if err != nil {
			return nil, err
		}
		return out, nil
	}
	_ = mk
	out, err := mk()
	return out, err
}

func PoolAttrs(pool, cloud, region string) metricapi.MeasurementOption {
	return metricapi.WithAttributes(
		attribute.String("atlas.pool", pool),
		attribute.String("cloud.provider", cloud),
		attribute.String("cloud.region", region),
	)
}

func WorkloadAttrs(tenant, partition, intent string) metricapi.MeasurementOption {
	return metricapi.WithAttributes(
		attribute.String("tenant", tenant),
		attribute.String("guardian.partition", partition),
		attribute.String("guardian.intent", intent),
	)
}

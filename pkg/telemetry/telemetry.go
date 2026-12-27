// Package telemetry wires up OpenTelemetry for Plaza binaries: traces and
// metrics, both sent over OTLP/gRPC to one endpoint (typically the OTel
// Collector).
//
// Init installs the global tracer and meter providers, so everything that is
// already instrumented reports through them without being told: the gRPC
// servers and clients, the HTTP handlers, the Redis client and the Postgres
// pool. It also starts the Go runtime metrics. Nothing waits for the
// collector; a binary starts, and keeps running, with the collector down.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

const (
	exportTimeout = 5 * time.Second
	// metricInterval is how often metrics are pushed to the endpoint. It
	// matches the dev Prometheus scrape interval, so a scrape never sees
	// values older than one interval.
	metricInterval = 15 * time.Second
)

// Config controls telemetry setup. Sensible defaults: SampleRatio=1.0 for
// dev, 0.1 for prod (configured via env, not hardcoded here).
type Config struct {
	ServiceName    string
	ServiceVersion string
	Environment    string  // "dev" | "staging" | "prod"
	Endpoint       string  // "otel-collector:4317"; empty turns telemetry off
	SampleRatio    float64 // share of traces kept, 0..1; clamped
}

// Init configures the global tracer provider, meter provider and propagator.
// The returned shutdown flushes pending spans and metrics; defer it from
// main.
func Init(ctx context.Context, cfg Config) (shutdown func(context.Context) error, err error) {
	if cfg.Endpoint == "" {
		return noop, nil
	}
	if cfg.SampleRatio < 0 {
		cfg.SampleRatio = 0
	}
	if cfg.SampleRatio > 1 {
		cfg.SampleRatio = 1
	}

	res, err := newResource(cfg)
	if err != nil {
		return nil, fmt.Errorf("resource: %w", err)
	}

	traces, err := otlptrace.New(ctx, otlptracegrpc.NewClient(
		otlptracegrpc.WithEndpoint(cfg.Endpoint),
		otlptracegrpc.WithInsecure(),
		otlptracegrpc.WithTimeout(exportTimeout),
	))
	if err != nil {
		return nil, fmt.Errorf("otlp trace exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traces,
			sdktrace.WithBatchTimeout(5*time.Second),
			sdktrace.WithMaxExportBatchSize(512),
		),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(
			sdktrace.TraceIDRatioBased(cfg.SampleRatio),
		)),
	)

	metrics, err := otlpmetricgrpc.New(ctx,
		otlpmetricgrpc.WithEndpoint(cfg.Endpoint),
		otlpmetricgrpc.WithInsecure(),
		otlpmetricgrpc.WithTimeout(exportTimeout),
	)
	if err != nil {
		_ = tp.Shutdown(ctx)
		return nil, fmt.Errorf("otlp metric exporter: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metrics,
			sdkmetric.WithInterval(metricInterval),
			sdkmetric.WithTimeout(exportTimeout),
		)),
	)
	shutdown = func(ctx context.Context) error {
		return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx))
	}

	if err := runtime.Start(runtime.WithMeterProvider(mp)); err != nil {
		_ = shutdown(ctx)
		return nil, fmt.Errorf("runtime metrics: %w", err)
	}

	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return shutdown, nil
}

// newResource describes this process to the backend, on top of what the SDK
// detects by itself. The attributes carry no schema URL of their own and
// take the SDK's: naming one here made Init fail as soon as the SDK moved to
// a newer schema, which every SDK upgrade can do.
//
// service.instance.id is new for every process. Without it two replicas of
// one service report the same series and the collector cannot tell them
// apart.
func newResource(cfg Config) (*resource.Resource, error) {
	return resource.Merge(resource.Default(), resource.NewSchemaless(
		semconv.ServiceName(cfg.ServiceName),
		semconv.ServiceVersion(cfg.ServiceVersion),
		semconv.ServiceInstanceID(uuid.NewString()),
		semconv.DeploymentEnvironmentNameKey.String(cfg.Environment),
	))
}

func noop(context.Context) error { return nil }

package telemetry

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
)

// NewTracerProvider sets up tracing for service and makes it the global
// provider, with W3C trace-context propagation (so trace IDs travel in Kafka
// record headers and HTTP requests). Spans go over OTLP/HTTP to endpoint
// (host:port of the Collector), batched in the background.
//
// sampleRatio is the share of new traces kept (0.05 keeps 5%). A span whose
// parent was sampled is always kept, so a trace is never cut in half between
// services.
//
// Export problems, such as the Collector being down, are logged as warnings
// and never stop the service. Call Shutdown on the result before exiting, so
// buffered spans are sent.
func NewTracerProvider(ctx context.Context, log *slog.Logger, service, endpoint string, sampleRatio float64) (*sdktrace.TracerProvider, error) {
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpoint(endpoint), otlptracehttp.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("creating OTLP trace exporter for %s: %w", endpoint, err)
	}
	tp := newTracerProvider(service, sampleRatio, sdktrace.WithBatcher(exp))

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		log.Warn("tracing problem", "error", err)
	}))
	return tp, nil
}

// newTracerProvider builds the provider without touching globals, so tests can
// give it an in-memory exporter.
func newTracerProvider(service string, sampleRatio float64, export sdktrace.TracerProviderOption) *sdktrace.TracerProvider {
	return sdktrace.NewTracerProvider(
		export,
		sdktrace.WithResource(resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(service))),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRatio))),
	)
}

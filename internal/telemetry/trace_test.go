package telemetry

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestTracerProviderSampling(t *testing.T) {
	sampledParent := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{1},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	}))
	tests := []struct {
		name   string
		ratio  float64
		parent context.Context
		want   int
	}{
		{"ratio 1 keeps every new trace", 1, context.Background(), 1},
		{"ratio 0 drops every new trace", 0, context.Background(), 0},
		{"a sampled parent is always followed", 0, sampledParent, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := newTracerProvider("simulator", tt.ratio, sdktrace.WithSyncer(exp))
			defer func() { _ = tp.Shutdown(context.Background()) }()

			_, span := tp.Tracer("test").Start(tt.parent, "positions publish")
			span.End()

			spans := exp.GetSpans()
			if len(spans) != tt.want {
				t.Fatalf("want %d exported spans, got %d", tt.want, len(spans))
			}
			if tt.want == 0 {
				return
			}
			var service string
			for _, kv := range spans[0].Resource.Attributes() {
				if kv.Key == "service.name" {
					service = kv.Value.AsString()
				}
			}
			if service != "simulator" {
				t.Errorf("service.name = %q, want simulator", service)
			}
		})
	}
}

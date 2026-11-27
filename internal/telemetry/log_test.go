package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestNewLoggerWritesJSONWithService(t *testing.T) {
	var buf bytes.Buffer
	log := NewLogger(&buf, "simulator", slog.LevelInfo)

	log.Info("batch flushed", "rows", 42)

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("output is not one JSON object: %v\n%s", err, buf.String())
	}
	want := map[string]any{
		"level":   "INFO",
		"msg":     "batch flushed",
		"service": "simulator",
		"rows":    float64(42), // JSON numbers decode as float64
	}
	for k, v := range want {
		if rec[k] != v {
			t.Errorf("field %q: want %v, got %v", k, v, rec[k])
		}
	}
	if _, ok := rec["time"]; !ok {
		t.Error("record has no time field")
	}
}

func TestNewLoggerFiltersByLevel(t *testing.T) {
	var buf bytes.Buffer
	log := NewLogger(&buf, "server", slog.LevelWarn)

	log.Debug("hidden")
	log.Info("hidden")
	log.Warn("shown")
	log.Error("shown")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 records at warn and above, got %d:\n%s", len(lines), buf.String())
	}
	for _, l := range lines {
		if !strings.Contains(l, `"msg":"shown"`) {
			t.Errorf("unexpected record: %s", l)
		}
	}
}

func TestLoggerAddsTraceIDsInsideASampledSpan(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := newTracerProvider("server", 1, sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	unsampled := newTracerProvider("server", 0, sdktrace.WithSyncer(exp))
	defer func() { _ = unsampled.Shutdown(context.Background()) }()

	sampledCtx, span := tp.Tracer("test").Start(context.Background(), "positions write")
	defer span.End()
	unsampledCtx, quiet := unsampled.Tracer("test").Start(context.Background(), "positions write")
	defer quiet.End()

	tests := []struct {
		name      string
		ctx       context.Context
		wantTrace string
		wantSpan  string
	}{
		{"inside a sampled span", sampledCtx, span.SpanContext().TraceID().String(), span.SpanContext().SpanID().String()},
		{"inside an unsampled span", unsampledCtx, "", ""},
		{"no span", context.Background(), "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			// With and WithGroup must keep the trace fields.
			log := NewLogger(&buf, "server", slog.LevelInfo).With("batch", 1).WithGroup("g")

			log.InfoContext(tt.ctx, "batch written")

			var rec map[string]any
			if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
				t.Fatalf("not JSON: %v\n%s", err, buf.String())
			}
			got, _ := rec["trace_id"].(string)
			gotSpan, _ := rec["span_id"].(string)
			if got != tt.wantTrace || gotSpan != tt.wantSpan {
				t.Errorf("trace_id=%q span_id=%q, want %q %q\n%s", got, gotSpan, tt.wantTrace, tt.wantSpan, buf.String())
			}
		})
	}
}

// Package telemetry sets up logging, metrics and tracing for both binaries.
package telemetry

import (
	"context"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

// NewLogger returns a JSON logger that writes to w, drops records below level,
// and tags every record with the service name so logs from different binaries
// can be told apart once they share a backend.
//
// A record logged with a context (InfoContext, WarnContext, ...) that carries a
// sampled span also gets trace_id and span_id, so a log line can be matched to
// its trace in Jaeger. Unsampled spans are left out: their IDs lead nowhere.
func NewLogger(w io.Writer, service string, level slog.Level) *slog.Logger {
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return slog.New(newTraceHandler(h)).With(slog.String("service", service))
}

// traceHandler adds the active span's IDs to each record, always at the top
// level of the JSON line. slog would put attributes added in Handle inside any
// open group, so the handler keeps the root and replays With/WithGroup calls
// after adding the IDs. That costs a little, but only for sampled records.
type traceHandler struct {
	slog.Handler              // root with every With/WithGroup applied
	root         slog.Handler // before any With/WithGroup
	ops          []func(slog.Handler) slog.Handler
}

func newTraceHandler(h slog.Handler) traceHandler {
	return traceHandler{Handler: h, root: h}
}

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsSampled() {
		return h.Handler.Handle(ctx, r)
	}
	inner := h.root.WithAttrs([]slog.Attr{
		slog.String("trace_id", sc.TraceID().String()),
		slog.String("span_id", sc.SpanID().String()),
	})
	for _, op := range h.ops {
		inner = op(inner)
	}
	return inner.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h.with(func(x slog.Handler) slog.Handler { return x.WithAttrs(attrs) })
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return h.with(func(x slog.Handler) slog.Handler { return x.WithGroup(name) })
}

func (h traceHandler) with(op func(slog.Handler) slog.Handler) traceHandler {
	ops := append(h.ops[:len(h.ops):len(h.ops)], op) // copy, never share the backing array
	return traceHandler{Handler: op(h.Handler), root: h.root, ops: ops}
}

package pipeline

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// tracerName identifies this package's spans.
const tracerName = "github.com/collinsbwl/Fleet-Pulse/internal/pipeline"

const (
	spanWrite = "positions write" // a traced record's batch being saved to Postgres
	spanPush  = "positions push"  // a traced record's batch being handed to browsers
)

// batchSpans is one span per traced record in a batch, all for the same step.
type batchSpans struct {
	first trace.Span // the first traced record's span; nil if none was traced
	all   []trace.Span
}

// startSpans starts a span called name for every record whose trace was
// sampled, as a child of that record's context. A batch mixes records from many
// traces and runs as one operation, so each traced record gets its own span
// covering the step, and every span after the first links to the first, where
// the batch's database spans appear. Records that were not sampled get nothing.
func (p *Pipeline) startSpans(traces []context.Context, name string, batchSize int) batchSpans {
	var b batchSpans
	for _, rctx := range traces {
		if !trace.SpanContextFromContext(rctx).IsSampled() {
			continue
		}
		opts := []trace.SpanStartOption{trace.WithAttributes(attribute.Int("fleet.batch.size", batchSize))}
		if b.first != nil {
			opts = append(opts, trace.WithLinks(trace.Link{SpanContext: b.first.SpanContext()}))
		}
		_, span := p.opts.Tracer.Start(rctx, name, opts...)
		if b.first == nil {
			b.first = span
		}
		b.all = append(b.all, span)
	}
	return b
}

// event records a failed attempt on every span without ending them.
func (b batchSpans) event(msg string, err error) {
	for _, s := range b.all {
		s.AddEvent(msg, trace.WithAttributes(attribute.String("error", err.Error())))
	}
}

// end ends every span, marking them failed when err is not nil.
func (b batchSpans) end(err error) {
	for _, s := range b.all {
		if err != nil {
			s.RecordError(err)
			s.SetStatus(codes.Error, err.Error())
		}
		s.End()
	}
}

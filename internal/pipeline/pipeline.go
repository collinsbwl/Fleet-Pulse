// Package pipeline moves positions from Redpanda to PostgreSQL with
// at-least-once delivery: a batch is committed back to Redpanda only after it
// has been written, so a crash replays records instead of losing them. Writes
// are idempotent, so replays do no harm.
package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/client_golang/prometheus"

	fleetpulsev1 "github.com/collinsbwl/Fleet-Pulse/internal/pb/fleetpulse/v1"
	"github.com/collinsbwl/Fleet-Pulse/internal/telemetry"
)

// Source is where records come from; *kafka.Consumer satisfies it.
type Source interface {
	Poll(ctx context.Context, max int) ([]*kgo.Record, error)
	Commit(ctx context.Context, recs []*kgo.Record) error
}

// Sink is where positions are stored; *store.Store satisfies it.
type Sink interface {
	WriteBatch(ctx context.Context, ps []*fleetpulsev1.Position) error
}

// Publisher is told about every batch once it has been written to the Sink.
// *feed.Publisher satisfies it.
//
// Publish runs on the pipeline's own goroutine, so it must return quickly and
// never block. It must not keep the slice or its elements after returning: the
// pipeline reuses them for the next batch.
type Publisher interface {
	Publish(positions []*fleetpulsev1.Position)
}

// Options tune batching. Zero values take the defaults.
type Options struct {
	// Publisher, if set, receives each batch right after it is written. A batch
	// that failed to write is never published, so a browser can't see a position
	// the database doesn't have.
	Publisher Publisher

	// Metrics, if set, are updated as records are read and written. Without it
	// the pipeline keeps unregistered metrics that nobody sees.
	Metrics *telemetry.Pipeline

	// Tracer starts the write and push spans of traced records. It defaults to
	// the global tracer provider, which records nothing until one is set up.
	Tracer trace.Tracer

	// InjectDelay, for drills only, makes every saved batch wait this long
	// before it is pushed and its freshness recorded, so the freshness SLO burns
	// and its alert can be tested. It holds up the whole loop, so lag grows too.
	InjectDelay time.Duration

	MaxBatch     int           // flush once this many records are buffered (default 1000)
	FlushEvery   time.Duration // flush this long after the first buffered record (default 250ms)
	RetryBackoff time.Duration // first wait after a failed write; doubles up to 10s (default 1s)
	CommitWait   time.Duration // time allowed for one commit (default 10s)
	StatsEvery   time.Duration // how often to log throughput (default 5s)

	// WriteTimeout bounds one write attempt. A write already running when
	// shutdown starts is allowed to finish, up to this long (default 5s).
	WriteTimeout time.Duration
	// ShutdownFlush bounds the final flush of the buffered batch (default 5s).
	// Docker waits 10 s after SIGTERM before killing the container.
	ShutdownFlush time.Duration
}

func (o *Options) setDefaults() {
	if o.MaxBatch <= 0 {
		o.MaxBatch = 1000
	}
	if o.FlushEvery <= 0 {
		o.FlushEvery = 250 * time.Millisecond
	}
	if o.RetryBackoff <= 0 {
		o.RetryBackoff = time.Second
	}
	if o.CommitWait <= 0 {
		o.CommitWait = 10 * time.Second
	}
	if o.StatsEvery <= 0 {
		o.StatsEvery = 5 * time.Second
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 5 * time.Second
	}
	if o.ShutdownFlush <= 0 {
		o.ShutdownFlush = 5 * time.Second
	}
	if o.Metrics == nil {
		o.Metrics = telemetry.NewPipeline(nil)
	}
	if o.Tracer == nil {
		o.Tracer = otel.Tracer(tracerName)
	}
}

// Stats counts what the pipeline has done since it started.
type Stats struct {
	Written   uint64 // positions stored
	Dropped   uint64 // records skipped because they could not be decoded or were invalid
	Batches   uint64 // batches written
	WriteFail uint64 // failed write attempts, including ones that later succeeded
}

// Pipeline is one consume → write → commit loop. Run it from one goroutine.
type Pipeline struct {
	src  Source
	sink Sink
	log  *slog.Logger
	opts Options

	stats Stats
}

// New builds a pipeline. It does nothing until Run is called.
func New(src Source, sink Sink, log *slog.Logger, opts Options) *Pipeline {
	opts.setDefaults()
	return &Pipeline{src: src, sink: sink, log: log, opts: opts}
}

// Stats returns the counters. Call it only after Run has returned.
func (p *Pipeline) Stats() Stats { return p.stats }

// Run loops until ctx ends, then stops reading, makes a final attempt to write
// and commit whatever is buffered (bounded by Options.ShutdownFlush), and
// returns nil. A batch that could not be written is left uncommitted, so it is
// redelivered after a restart.
func (p *Pipeline) Run(ctx context.Context) error {
	var (
		recs      []*kgo.Record // every polled record, for the commit
		positions []*fleetpulsev1.Position
		traces    []context.Context // each position's record context, carrying its trace
		firstAt   time.Time         // when the oldest buffered record arrived

		lastReport  = time.Now()
		lastWritten = p.stats.Written
	)

	for {
		// While a batch is waiting, poll only until its flush deadline.
		pollCtx, cancel := ctx, context.CancelFunc(func() {})
		if len(recs) > 0 {
			pollCtx, cancel = context.WithDeadline(ctx, firstAt.Add(p.opts.FlushEvery))
		}
		got, err := p.src.Poll(pollCtx, p.opts.MaxBatch-len(recs))
		cancel()

		stopping := ctx.Err() != nil || errors.Is(err, kgo.ErrClientClosed)
		if err != nil && !stopping && !errors.Is(err, context.DeadlineExceeded) {
			p.log.Warn("fetch problem", "error", err)
			if len(got) == 0 {
				sleep(ctx, 100*time.Millisecond) // don't spin on a persistent error
			}
		}

		// Keep records that arrived even on the way out: the client has already
		// counted them as consumed.
		if len(got) > 0 {
			if len(recs) == 0 {
				firstAt = time.Now()
			}
			recs = append(recs, got...)
			decoded, decodedTraces, dropped := decode(p.log, got)
			positions = append(positions, decoded...)
			traces = append(traces, decodedTraces...)
			p.stats.Dropped += uint64(dropped)
			p.opts.Metrics.Consumed.Add(float64(len(got)))
			p.opts.Metrics.Dropped.Add(float64(dropped))
		}

		if stopping {
			p.drain(ctx, recs, positions, traces)
			return nil
		}

		if len(recs) >= p.opts.MaxBatch || (len(recs) > 0 && time.Since(firstAt) >= p.opts.FlushEvery) {
			if !p.flush(ctx, recs, positions, traces) {
				return nil // shutting down mid-write; nothing committed
			}
			recs, positions = recs[:0], positions[:0]
			clear(traces) // drop references to finished spans
			traces = traces[:0]
		}

		if since := time.Since(lastReport); since >= p.opts.StatsEvery {
			p.log.Info("pipeline throughput",
				"msgs_per_sec", float64(p.stats.Written-lastWritten)/since.Seconds(),
				"written_total", p.stats.Written, "dropped_total", p.stats.Dropped,
				"batches_total", p.stats.Batches, "write_failures_total", p.stats.WriteFail)
			lastReport, lastWritten = time.Now(), p.stats.Written
		}
	}
}

// flush writes the batch and then commits it. A failed write is retried until
// it succeeds, and nothing else is read in the meantime, so a database outage
// shows up as growing lag instead of lost data. It returns false only if ctx
// ended before the batch was written.
//
// traces holds each position's record context. Traced records get a write span
// covering every attempt and a push span; the database calls appear under the
// first traced record's write span.
func (p *Pipeline) flush(ctx context.Context, recs []*kgo.Record, positions []*fleetpulsev1.Position, traces []context.Context) bool {
	writeSpans := p.startSpans(traces, spanWrite, len(positions))
	// ctx decides whether to try again, not whether a write already under way
	// may finish: cancelling it mid-write would roll the batch back. The
	// write's context carries the first traced record's write span, so the
	// database spans and log lines join that trace.
	baseCtx := context.WithoutCancel(ctx)
	if writeSpans.first != nil {
		baseCtx = trace.ContextWithSpan(baseCtx, writeSpans.first)
	}

	backoff := p.opts.RetryBackoff
	for {
		start := time.Now()
		writeCtx, cancelWrite := context.WithTimeout(baseCtx, p.opts.WriteTimeout)
		err := p.sink.WriteBatch(writeCtx, positions)
		cancelWrite()
		if err == nil {
			writeSpans.end(nil)
			now := time.Now()
			p.opts.Metrics.WriteDuration.Observe(now.Sub(start).Seconds())
			p.opts.Metrics.Written.Add(float64(len(positions)))
			p.stats.Written += uint64(len(positions))
			p.stats.Batches++
			p.push(now, positions, traces)
			p.log.DebugContext(baseCtx, "batch written",
				"records", len(recs), "positions", len(positions), "write_ms", now.Sub(start).Milliseconds())
			break
		}
		if ctx.Err() != nil {
			writeSpans.end(err)
			return false
		}
		p.stats.WriteFail++
		p.opts.Metrics.WriteErrors.Inc()
		writeSpans.event("write failed; retrying", err)
		p.log.WarnContext(baseCtx, "write failed; retrying the same batch",
			"error", err, "records", len(recs), "retry_in", backoff.String())
		if !sleep(ctx, backoff) {
			writeSpans.end(err)
			return false
		}
		backoff = min(backoff*2, 10*time.Second)
	}

	// Commit even the records that were dropped, so one bad message can't
	// hold its partition back forever. A failed commit is not fatal: the batch
	// is redelivered and the idempotent write absorbs it.
	commitCtx, cancel := context.WithTimeout(baseCtx, p.opts.CommitWait)
	defer cancel()
	if err := p.src.Commit(commitCtx, recs); err != nil {
		p.log.WarnContext(baseCtx, "commit failed; records will be redelivered", "error", err)
	}
	return true
}

// push records freshness for a saved batch and hands it to the publisher.
//
// Freshness is taken once the batch is saved and about to be pushed, whether
// or not a browser is connected, so the SLI has data at all times. A traced
// position's observation carries its trace ID as an exemplar, so a point on a
// freshness chart links to its trace.
func (p *Pipeline) push(now time.Time, positions []*fleetpulsev1.Position, traces []context.Context) {
	pushSpans := p.startSpans(traces, spanPush, len(positions))
	if p.opts.InjectDelay > 0 {
		time.Sleep(p.opts.InjectDelay)
		now = time.Now()
	}
	exemplars, _ := p.opts.Metrics.Freshness.(prometheus.ExemplarObserver)
	for i, pos := range positions {
		age := now.Sub(pos.GetEventTime().AsTime()).Seconds()
		if sc := trace.SpanContextFromContext(traces[i]); sc.IsSampled() && exemplars != nil {
			exemplars.ObserveWithExemplar(age, prometheus.Labels{"trace_id": sc.TraceID().String()})
			continue
		}
		p.opts.Metrics.Freshness.Observe(age)
	}
	// Publish before committing: the commit can take a while and browsers
	// shouldn't wait for it.
	if p.opts.Publisher != nil && len(positions) > 0 {
		p.opts.Publisher.Publish(positions)
	}
	pushSpans.end(nil)
}

// drain is the last step of a shutdown: write and commit what is buffered, within
// Options.ShutdownFlush. If that fails the batch stays uncommitted and is
// redelivered on the next start.
func (p *Pipeline) drain(ctx context.Context, recs []*kgo.Record, positions []*fleetpulsev1.Position, traces []context.Context) {
	if len(recs) == 0 {
		p.log.Info("shutting down; nothing buffered to flush")
		return
	}
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.opts.ShutdownFlush)
	defer cancel()

	if p.flush(flushCtx, recs, positions, traces) {
		p.log.Info("shutting down; final batch flushed", "records", len(recs), "positions", len(positions))
		return
	}
	p.log.Warn("shutting down; final batch not written and left uncommitted for redelivery", "records", len(recs))
}

// decode turns records into positions. A record that is not valid Protobuf, or
// has no vehicle ID or event time, can never be stored, so it is logged and
// dropped here instead of failing a whole batch later.
//
// traces holds, for each position, its record's context, which carries the
// record's trace when the consumer is instrumented.
func decode(log *slog.Logger, recs []*kgo.Record) (positions []*fleetpulsev1.Position, traces []context.Context, dropped int) {
	positions = make([]*fleetpulsev1.Position, 0, len(recs))
	traces = make([]context.Context, 0, len(recs))
	for _, r := range recs {
		rctx := r.Context
		if rctx == nil {
			rctx = context.Background()
		}
		var p fleetpulsev1.Position
		if err := proto.Unmarshal(r.Value, &p); err != nil {
			log.WarnContext(rctx, "dropping undecodable record",
				"partition", r.Partition, "offset", r.Offset, "key", string(r.Key), "error", err)
			dropped++
			continue
		}
		if p.GetVehicleId() == "" || p.GetEventTime() == nil {
			log.WarnContext(rctx, "dropping invalid record",
				"partition", r.Partition, "offset", r.Offset, "key", string(r.Key),
				"reason", "missing vehicle id or event time")
			dropped++
			continue
		}
		positions = append(positions, &p)
		traces = append(traces, rctx)
	}
	return positions, traces, dropped
}

// sleep waits d or until ctx ends, and reports whether the full wait happened.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

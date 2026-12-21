// Command server consumes vehicle positions from Redpanda and stores them in
// PostgreSQL. It serves the map page, the vehicles API, the live WebSocket feed
// and health endpoints, and Prometheus metrics at /metrics.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"

	"github.com/collinsbwl/Fleet-Pulse/internal/config"
	"github.com/collinsbwl/Fleet-Pulse/internal/feed"
	"github.com/collinsbwl/Fleet-Pulse/internal/httpapi"
	"github.com/collinsbwl/Fleet-Pulse/internal/kafka"
	"github.com/collinsbwl/Fleet-Pulse/internal/pipeline"
	"github.com/collinsbwl/Fleet-Pulse/internal/store"
	"github.com/collinsbwl/Fleet-Pulse/internal/telemetry"
	"github.com/collinsbwl/Fleet-Pulse/internal/ws"
	"github.com/collinsbwl/Fleet-Pulse/web"
)

const (
	connectTimeout   = 10 * time.Second
	httpStopTimeout  = 3 * time.Second
	traceStopTimeout = 3 * time.Second
)

// The pipeline depends on interfaces; these fail the build if the real
// consumer or store stops satisfying them.
var (
	_ pipeline.Source       = (*kafka.Consumer)(nil)
	_ pipeline.Sink         = (*store.Store)(nil)
	_ httpapi.VehicleSource = (*store.Store)(nil)
	_ pipeline.Publisher    = (*feed.Publisher)(nil)
	_ feed.Hub              = (*ws.Hub)(nil)
)

func main() {
	if err := run(); err != nil {
		slog.Error("server failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := telemetry.NewLogger(os.Stdout, "server", cfg.LogLevel)
	slog.SetDefault(log)

	// sigCtx ends on SIGTERM or Ctrl-C. runCtx also ends if the HTTP server dies,
	// so a failed listener takes the whole process down instead of leaving a
	// pipeline running with no health endpoint.
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancelRun := context.WithCancel(sigCtx)
	defer cancelRun()

	// Parent-based sampling: the server keeps exactly the traces the simulator
	// sampled, carried in each record's headers.
	tp, err := telemetry.NewTracerProvider(sigCtx, log, "server", cfg.OTLPEndpoint, cfg.TraceSampleRatio)
	if err != nil {
		return err
	}
	// Deferred first, so it runs last: after the final flush and the hub close.
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), traceStopTimeout)
		defer cancel()
		if err := tp.Shutdown(stopCtx); err != nil {
			log.Warn("tracer did not flush cleanly", "error", err)
		}
	}()

	connectCtx, cancel := context.WithTimeout(sigCtx, connectTimeout)
	defer cancel()
	db, err := store.New(connectCtx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer db.Close()

	// kotel reads each record's trace context from its headers and starts a
	// "positions receive" span under the simulator's publish span.
	consumeTracer := kotel.NewTracer(
		kotel.TracerProvider(tp),
		kotel.ConsumerGroup(cfg.KafkaGroup),
		kotel.KeyFormatter(func(r *kgo.Record) (string, error) { return string(r.Key), nil }),
	)
	consumer, err := kafka.NewConsumer(connectCtx, cfg.KafkaBrokers, cfg.KafkaGroup, cfg.KafkaTopic,
		kgo.WithHooks(kotel.NewKotel(kotel.WithTracer(consumeTracer)).Hooks()...))
	if err != nil {
		return err
	}
	defer consumer.Close()

	health := httpapi.NewHealth(0,
		httpapi.Check{Name: "postgres", Ping: db.Ping},
		httpapi.Check{Name: "redpanda", Ping: consumer.Ping},
	)
	// As soon as shutdown starts, report not-ready so nothing sends us new work.
	context.AfterFunc(sigCtx, health.SetDraining)

	mux := http.NewServeMux()
	health.Register(mux)
	reg := telemetry.NewRegistry()
	httpMetrics := telemetry.NewHTTP(reg)
	mux.Handle("GET /metrics", telemetry.MetricsHandler(reg))
	httpapi.RegisterVehicles(mux, db, log)
	httpapi.RegisterFleet(mux, db, log)
	hub := ws.NewHub(log, ws.Options{Metrics: httpMetrics})
	telemetry.RegisterHub(reg, hub.Clients, hub.Dropped)
	telemetry.RegisterLag(reg, log, consumer.Lag)
	mux.Handle("GET /ws", hub.Handler())
	httpapi.RegisterStatic(mux, web.Files, cfg.MapboxToken)
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: httpapi.Instrument(mux, httpMetrics), ReadHeaderTimeout: 5 * time.Second}

	httpErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			httpErr <- fmt.Errorf("http server: %w", err)
			cancelRun()
		}
	}()

	log.Info("server starting",
		"brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic, "group", cfg.KafkaGroup, "http", cfg.HTTPAddr)

	// Blocks until shutdown. On the way out the pipeline stops reading and makes
	// a final attempt to write and commit its buffered batch.
	// After each batch is safely written, the pipeline hands it to the publisher,
	// which sends the newest position of each vehicle to every browser on /ws.
	p := pipeline.New(consumer, db, log, pipeline.Options{
		Publisher:   feed.NewPublisher(hub, log),
		Metrics:     telemetry.NewPipeline(reg),
		InjectDelay: cfg.InjectDelay,
	})
	if cfg.InjectDelay > 0 {
		log.Warn("INJECT_DELAY_MS is set: every batch waits before it is pushed (drill mode)", "delay", cfg.InjectDelay.String())
	}
	runErr := p.Run(runCtx)

	log.Info("shutting down; stopping http server")
	stopCtx, cancelStop := context.WithTimeout(context.WithoutCancel(sigCtx), httpStopTimeout)
	defer cancelStop()
	// http.Server.Shutdown does not wait for WebSocket connections, so close the
	// hub first: every browser gets a "going away" close frame.
	if err := hub.Close(stopCtx); err != nil {
		log.Warn("websocket clients did not close in time", "error", err)
	}
	if err := srv.Shutdown(stopCtx); err != nil {
		log.Warn("http server did not stop cleanly", "error", err)
	}

	s := p.Stats()
	log.Info("server stopped",
		"written", s.Written, "dropped", s.Dropped, "batches", s.Batches, "write_failures", s.WriteFail)

	select {
	case err := <-httpErr:
		return err
	default:
	}
	return runErr
}

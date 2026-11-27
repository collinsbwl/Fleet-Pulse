package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRegistry returns a Prometheus registry that already reports Go runtime
// metrics (goroutines, heap, GC) and process metrics (CPU, memory, open file
// descriptors). It is a dedicated registry rather than the package-level default,
// so tests stay isolated and later tasks register their own metrics on it
// explicitly.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}

// MetricsHandler serves reg at GET /metrics. It speaks OpenMetrics when the
// scraper asks for it, because exemplars are only carried in that format.
func MetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{EnableOpenMetrics: true})
}

// Pipeline holds the server's consume → write metrics. Build it with
// NewPipeline; the zero value is not usable.
type Pipeline struct {
	Consumed      prometheus.Counter   // records read from Redpanda
	Dropped       prometheus.Counter   // records skipped as undecodable or invalid
	Written       prometheus.Counter   // positions stored in Postgres
	WriteDuration prometheus.Histogram // time taken by each successful batch write
	WriteErrors   prometheus.Counter   // failed write attempts, including ones later retried

	// Freshness is the freshness SLI: for every stored position, the time from
	// its event time until it is ready to push to browsers.
	Freshness prometheus.Histogram
}

// FreshnessBuckets surround the 2 s freshness target, with 2 s itself a bucket
// edge so the SLI's good/total ratio needs no interpolation. 10 s catches
// outages.
var FreshnessBuckets = []float64{0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10}

// NewPipeline creates the pipeline metrics and registers them on reg. Pass a nil
// reg to get working metrics that are reported nowhere (useful in tests).
func NewPipeline(reg prometheus.Registerer) *Pipeline {
	m := &Pipeline{
		Consumed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fleet_messages_consumed_total",
			Help: "Records read from Redpanda by the server.",
		}),
		Dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fleet_messages_dropped_total",
			Help: "Records skipped because they could not be decoded or were invalid.",
		}),
		Written: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fleet_positions_written_total",
			Help: "Positions stored in PostgreSQL.",
		}),
		WriteDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "fleet_batch_write_duration_seconds",
			Help: "Time taken by each successful batch write to PostgreSQL.",
			// 1 ms to about 4 s, doubling.
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 13),
		}),
		WriteErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fleet_batch_write_errors_total",
			Help: "Failed batch write attempts, including ones that later succeeded.",
		}),
		Freshness: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "fleet_freshness_seconds",
			Help:    "Time from a position's event time until it is saved and ready to push to browsers.",
			Buckets: FreshnessBuckets,
		}),
	}
	if reg != nil {
		reg.MustRegister(m.Consumed, m.Dropped, m.Written, m.WriteDuration, m.WriteErrors, m.Freshness)
	}
	return m
}

// RegisterHub reports the WebSocket hub's state on reg, read at scrape time:
// clients is the number of connected browsers and dropped counts browsers
// disconnected for being too slow.
func RegisterHub(reg prometheus.Registerer, clients func() int, dropped func() uint64) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "fleet_ws_clients",
			Help: "WebSocket clients connected to the live feed.",
		}, func() float64 { return float64(clients()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "fleet_ws_clients_dropped_total",
			Help: "WebSocket clients disconnected for being too slow.",
		}, func() float64 { return float64(dropped()) }),
	)
}

// RegisterProducer reports the simulator's send counters on reg, read at scrape
// time: sent counts records Redpanda acknowledged and failed counts records it
// did not.
func RegisterProducer(reg prometheus.Registerer, sent, failed func() uint64) {
	reg.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "fleet_messages_produced_total",
			Help: "Records acknowledged by Redpanda.",
		}, func() float64 { return float64(sent()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "fleet_produce_errors_total",
			Help: "Records Redpanda did not accept.",
		}, func() float64 { return float64(failed()) }),
	)
}

// HTTP holds the availability SLI metrics. Build it with NewHTTP.
type HTTP struct {
	Requests *prometheus.CounterVec   // by route pattern and status code
	Duration *prometheus.HistogramVec // request duration by route pattern
	Upgrades *prometheus.CounterVec   // WebSocket upgrade attempts by result
}

// RequestDurationBuckets run from 5 ms to 5 s. API calls here take a few
// milliseconds; the top buckets catch a slow database behind GET /vehicles.
var RequestDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// WebSocket upgrade results, the values of the result label on
// fleet_ws_upgrades_total.
const (
	UpgradeAccepted = "accepted" // handshake done, client registered
	UpgradeRejected = "rejected" // handshake refused (bad origin, not a WebSocket request)
	UpgradeClosed   = "closed"   // handshake done but the hub was shutting down
)

// NewHTTP creates the HTTP metrics and registers them on reg. Pass a nil reg to
// get working metrics that are reported nowhere.
func NewHTTP(reg prometheus.Registerer) *HTTP {
	m := &HTTP{
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fleet_http_requests_total",
			Help: "HTTP requests served, by route pattern and status code.",
		}, []string{"route", "code"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "fleet_http_request_duration_seconds",
			Help:    "Time to serve HTTP requests, by route pattern. WebSocket connections are not included.",
			Buckets: RequestDurationBuckets,
		}, []string{"route"}),
		Upgrades: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fleet_ws_upgrades_total",
			Help: "WebSocket upgrade attempts, by result.",
		}, []string{"result"}),
	}
	// Start every upgrade result at zero, so a rate() over it exists before the
	// first failure.
	for _, r := range []string{UpgradeAccepted, UpgradeRejected, UpgradeClosed} {
		m.Upgrades.WithLabelValues(r)
	}
	if reg != nil {
		reg.MustRegister(m.Requests, m.Duration, m.Upgrades)
	}
	return m
}

// LagFunc returns the consumer group's lag per partition: the records written to
// the partition that the group has not yet committed.
type LagFunc func(ctx context.Context) (map[int32]int64, error)

// lagTimeout bounds the lag lookup so a frozen broker can't hang a scrape.
const lagTimeout = 2 * time.Second

// RegisterLag reports consumer lag per partition on reg, looked up at scrape
// time. Lag is measured against committed offsets, so it keeps growing while the
// pipeline is stuck (for example during a Postgres outage). A failed lookup is
// logged and reported as fleet_consumer_lag_errors_total instead of a stale value.
func RegisterLag(reg prometheus.Registerer, log *slog.Logger, lag LagFunc) {
	reg.MustRegister(&lagCollector{
		log: log,
		lag: lag,
		desc: prometheus.NewDesc("fleet_consumer_lag",
			"Records in each partition not yet committed by the server's consumer group.",
			[]string{"partition"}, nil),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fleet_consumer_lag_errors_total",
			Help: "Consumer lag lookups that failed.",
		}),
	})
}

type lagCollector struct {
	log    *slog.Logger
	lag    LagFunc
	desc   *prometheus.Desc
	errors prometheus.Counter
}

func (c *lagCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
	c.errors.Describe(ch)
}

func (c *lagCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), lagTimeout)
	defer cancel()
	lags, err := c.lag(ctx)
	if err != nil {
		c.errors.Inc()
		c.log.Warn("consumer lag lookup failed", "error", err)
	}
	for p, n := range lags {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(n), strconv.Itoa(int(p)))
	}
	c.errors.Collect(ch)
}

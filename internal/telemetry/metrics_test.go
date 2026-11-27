package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestMetricsHandlerServesRuntimeMetrics(t *testing.T) {
	h := MetricsHandler(NewRegistry())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	// One series from the Go collector. Process metrics are skipped here because
	// the process collector reports nothing on some platforms.
	for _, want := range []string{"go_goroutines", "go_memstats_alloc_bytes"} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q", want)
		}
	}
}

func TestPipelineMetricsAreRegistered(t *testing.T) {
	reg := NewRegistry()
	m := NewPipeline(reg)
	m.Consumed.Add(3)
	m.WriteDuration.Observe(0.02)

	body := scrape(t, reg)
	for _, want := range []string{
		"fleet_messages_consumed_total 3",
		"fleet_messages_dropped_total 0",
		"fleet_positions_written_total 0",
		"fleet_batch_write_errors_total 0",
		"fleet_batch_write_duration_seconds_count 1",
		`fleet_freshness_seconds_bucket{le="2"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape missing %q", want)
		}
	}
}

func TestFuncMetricsReadAtScrapeTime(t *testing.T) {
	reg := NewRegistry()
	clients, dropped, sent, failed := 2, uint64(1), uint64(0), uint64(4)
	RegisterHub(reg, func() int { return clients }, func() uint64 { return dropped })
	RegisterProducer(reg, func() uint64 { return sent }, func() uint64 { return failed })

	sent = 10 // changed after registering: the scrape must see the new value
	body := scrape(t, reg)
	for _, want := range []string{
		"fleet_ws_clients 2",
		"fleet_ws_clients_dropped_total 1",
		"fleet_messages_produced_total 10",
		"fleet_produce_errors_total 4",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape missing %q", want)
		}
	}
}

func TestLagPerPartition(t *testing.T) {
	tests := []struct {
		name       string
		lags       map[int32]int64
		err        error
		want       []string
		wantErrors string
	}{
		{
			name:       "all partitions",
			lags:       map[int32]int64{0: 5, 1: 0},
			want:       []string{`fleet_consumer_lag{partition="0"} 5`, `fleet_consumer_lag{partition="1"} 0`},
			wantErrors: "fleet_consumer_lag_errors_total 0",
		},
		{
			name:       "lookup failed",
			err:        errors.New("broker down"),
			wantErrors: "fleet_consumer_lag_errors_total 1",
		},
		{
			name:       "some partitions failed",
			lags:       map[int32]int64{2: 7},
			err:        errors.New("partition 3: not leader"),
			want:       []string{`fleet_consumer_lag{partition="2"} 7`},
			wantErrors: "fleet_consumer_lag_errors_total 1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := NewRegistry()
			RegisterLag(reg, slog.New(slog.NewTextHandler(io.Discard, nil)),
				func(context.Context) (map[int32]int64, error) { return tt.lags, tt.err })

			body := scrape(t, reg)
			for _, want := range append(tt.want, tt.wantErrors) {
				if !strings.Contains(body, want) {
					t.Errorf("scrape missing %q\n%s", want, body)
				}
			}
			if len(tt.want) == 0 && strings.Contains(body, "fleet_consumer_lag{") {
				t.Error("a failed lookup should report no lag series")
			}
		})
	}
}

func scrape(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	MetricsHandler(reg).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

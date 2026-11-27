package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/collinsbwl/Fleet-Pulse/internal/telemetry"
)

func TestInstrumentCountsByRouteAndCode(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ok", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("hi")) })
	mux.HandleFunc("GET /empty", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	m := telemetry.NewHTTP(nil)
	h := Instrument(mux, m)

	for _, path := range []string{"/ok", "/ok", "/empty", "/items/1", "/items/2", "/nope"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ok", nil))

	tests := []struct {
		route, code string
		want        float64
	}{
		{"GET /ok", "200", 2},
		{"GET /empty", "200", 1},
		{"GET /items/{id}", "503", 2}, // the pattern, not each path
		{unmatched, "404", 1},
		{unmatched, "405", 1}, // wrong method: the mux matched no pattern
	}
	for _, tt := range tests {
		if got := testutil.ToFloat64(m.Requests.WithLabelValues(tt.route, tt.code)); got != tt.want {
			t.Errorf("requests{route=%q,code=%q} = %v, want %v", tt.route, tt.code, got, tt.want)
		}
	}
	if n := testutil.CollectAndCount(m.Requests); n != len(tests) {
		t.Errorf("want %d series, got %d", len(tests), n)
	}
	// One duration series per route, whatever the status code.
	if n := testutil.CollectAndCount(m.Duration); n != 4 {
		t.Errorf("want 4 duration series (3 routes + unmatched), got %d", n)
	}
}

// A WebSocket handler must still be able to hijack the connection through the
// middleware, and the upgrade is recorded as 101.
func TestInstrumentLetsWebSocketsUpgrade(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_ = conn.Close(websocket.StatusNormalClosure, "")
	})
	m := telemetry.NewHTTP(nil)
	srv := httptest.NewServer(Instrument(mux, m))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatalf("dial through middleware: %v", err)
	}
	_, _, _ = conn.Read(ctx) // wait for the server's close
	_ = conn.CloseNow()

	deadline := time.Now().Add(2 * time.Second)
	for testutil.ToFloat64(m.Requests.WithLabelValues("GET /ws", "101")) != 1 {
		if time.Now().After(deadline) {
			t.Fatal(`want requests{route="GET /ws",code="101"} = 1`)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The socket's lifetime is not a request duration.
	if n := testutil.CollectAndCount(m.Duration); n != 0 {
		t.Errorf("a WebSocket upgrade should not be timed, got %d duration series", n)
	}
}

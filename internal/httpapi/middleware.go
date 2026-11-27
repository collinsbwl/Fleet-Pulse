package httpapi

import (
	"bufio"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/collinsbwl/Fleet-Pulse/internal/telemetry"
)

// unmatched is the route label for requests that matched no pattern, so stray
// paths can't create a new series each.
const unmatched = "unmatched"

// Instrument counts every request handled by mux in m.Requests, labelled with
// the route pattern that matched (such as "GET /vehicles") and the status code,
// and times it in m.Duration. It must wrap the ServeMux itself: the mux records
// the matched pattern on the request, which is read after the handler returns.
//
// A WebSocket upgrade (101) is counted but not timed: its handler returns only
// when the browser disconnects, so its "duration" is how long someone watched.
func Instrument(mux *http.ServeMux, m *telemetry.HTTP) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		mux.ServeHTTP(sw, r)

		route := r.Pattern
		if route == "" {
			route = unmatched
		}
		code := sw.code()
		m.Requests.WithLabelValues(route, strconv.Itoa(code)).Inc()
		if code != http.StatusSwitchingProtocols {
			m.Duration.WithLabelValues(route).Observe(time.Since(start).Seconds())
		}
	})
}

// statusWriter remembers the status code a handler sent.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// Hijack hands the connection to a WebSocket library. The upgrade response is
// written on the raw connection, so it is recorded here as 101.
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil && w.status == 0 {
		w.status = http.StatusSwitchingProtocols
	}
	return conn, brw, err
}

// Unwrap lets http.ResponseController reach the real writer (for Flush and
// deadlines).
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// code is the status sent, or 200 if the handler wrote nothing at all.
func (w *statusWriter) code() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

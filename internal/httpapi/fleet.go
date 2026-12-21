package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"regexp"
	"time"

	"github.com/collinsbwl/Fleet-Pulse/internal/store"
)

type FleetSource interface {
	FleetReport(context.Context, string) (store.FleetReport, error)
}

func RegisterFleet(mux *http.ServeMux, src FleetSource, log *slog.Logger) {
	valid := regexp.MustCompile(`^nyc-[0-9]{1,20}$`)
	mux.HandleFunc("GET /fleet", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("run")
		if !valid.MatchString(id) {
			writeJSON(w, 400, map[string]string{"error": "invalid run ID"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		report, err := src.FleetReport(ctx, id)
		if err != nil {
			log.ErrorContext(ctx, "fleet report unavailable", "error", err)
			writeJSON(w, 503, map[string]string{"error": "fleet history unavailable"})
			return
		}
		writeJSON(w, 200, report)
	})
}

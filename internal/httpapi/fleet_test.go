package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/collinsbwl/Fleet-Pulse/internal/store"
	"github.com/collinsbwl/Fleet-Pulse/internal/wire"
)

type reportSource struct{}

func (reportSource) FleetReport(ctx context.Context, id string) (store.FleetReport, error) {
	if id == "nyc-2" {
		return store.FleetReport{}, errors.New("unavailable")
	}
	return store.FleetReport{Run: id, Samples: 42}, nil
}

func TestFleetEndpoint(t *testing.T) {
	mux := http.NewServeMux()
	RegisterFleet(mux, reportSource{}, quiet)
	for _, tc := range []struct {
		id   string
		code int
	}{{"", 400}, {"nyc-1", 200}, {"nyc-2", 503}, {"nyc-1%25", 400}} {
		t.Run(tc.id, func(t *testing.T) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest("GET", "/fleet?run="+tc.id, nil))
			if rec.Code != tc.code {
				t.Fatal(rec.Code)
			}
			if rec.Code == 200 {
				var report store.FleetReport
				if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil || report.Run != tc.id || report.Samples != 42 {
					t.Fatal(rec.Body.String())
				}
			}
		})
	}
}

func TestRideSnapshot(t *testing.T) {
	state, battery := "to_pickup", float32(78.5)
	rec := do(t, &fakeSource{vehicles: []store.Vehicle{{ID: "nyc-1-v-00001", RideState: &state, BatteryPct: &battery}}}, "GET")
	var got []wire.Vehicle
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || len(got) != 1 || got[0].RideState == nil || *got[0].RideState != state || got[0].BatteryPct == nil || *got[0].BatteryPct != battery {
		t.Fatal(rec.Body.String())
	}
}

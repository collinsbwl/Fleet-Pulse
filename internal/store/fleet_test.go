package store

import (
	"math"
	"testing"
	"time"

	fleetpulsev1 "github.com/collinsbwl/Fleet-Pulse/internal/pb/fleetpulse/v1"
)

func TestFleetSignals(t *testing.T) {
	for _, tc := range []struct {
		name        string
		seconds     int
		speed, rate float64
		freeze      bool
		gap         int
		want        string
	}{
		{"parked", 15, 0, 0, true, -1, ""},
		{"nine seconds", 9, 30, 0, true, -1, ""},
		{"frozen", 12, 30, 0, true, -1, "gps"},
		{"speed boundary", 15, 10, 0, true, -1, ""},
		{"missing GPS sample", 15, 30, 0, true, 7, ""},
		{"short drive", 119, 30, 1, false, -1, ""},
		{"rate boundary", 120, 30, 0.75, false, -1, ""},
		{"drain", 120, 30, 1, false, -1, "battery"},
		{"missing battery sample", 130, 30, 1, false, 90, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := FleetReport{Start: t0, Cars: map[string]*CarReport{}, Buckets: make([]Bucket, 30)}
			var tr tracker
			for i := 0; i <= tc.seconds; i++ {
				if i == tc.gap {
					continue
				}
				lat := float64(i)
				if tc.freeze {
					lat = 0
				}
				r.add(&tr, sample{id: "v", at: t0.Add(time.Duration(i) * time.Second), lat: lat, speed: tc.speed, battery: 80 - float64(i)*tc.rate*tc.speed/3600})
			}
			if tc.want == "" && len(r.Incidents) != 0 || tc.want != "" && (len(r.Incidents) != 1 || r.Incidents[0].Kind != tc.want || !r.Incidents[0].End.Equal(tr.prev.at)) {
				t.Fatalf("unexpected incidents: %+v", r.Incidents)
			}
		})
	}
}

func TestFleetWindowAndSnapshot(t *testing.T) {
	s, prefix := testStore(t)
	state, battery := "occupied", float32(79)
	id := prefix + "-v-00001"
	var rows []*fleetpulsev1.Position
	for _, seconds := range []int{0, 1, 300} {
		p := pos(id, t0.Add(time.Duration(seconds)*time.Second), 40.75)
		p.RideState, p.BatteryPct = &state, &battery
		rows = append(rows, p)
	}
	other := pos(prefix+"2-v-00001", t0.Add(time.Hour), 40.75)
	other.RideState, other.BatteryPct = &state, &battery
	if err := s.WriteBatch(t.Context(), append(rows, other)); err != nil {
		t.Fatal(err)
	}
	r, err := s.FleetReport(t.Context(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	if r.Samples != 2 || r.Occupied != 2 || math.Abs(r.OccupiedKM-80.0/3600) > 1e-8 || len(r.Cars) != 1 || len(r.Buckets) != 30 || r.Cars[id].KM != 0 {
		t.Fatalf("report %+v", r)
	}
	latest, err := s.Latest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range latest {
		if v.ID == id && v.BatteryPct != nil && *v.BatteryPct == battery && v.RideState != nil && *v.RideState == state {
			return
		}
	}
	t.Fatal("missing ride in snapshot")
}

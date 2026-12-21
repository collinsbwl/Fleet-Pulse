package main

import (
	fleetpulsev1 "github.com/collinsbwl/Fleet-Pulse/internal/pb/fleetpulse/v1"
	"github.com/collinsbwl/Fleet-Pulse/internal/sim"
	"google.golang.org/protobuf/proto"
	"testing"
	"time"
)

func TestRidePosition(t *testing.T) {
	for _, tc := range []struct {
		state   sim.RideState
		battery float64
	}{{sim.Idle, 80}, {sim.ToPickup, 79.5}, {sim.Occupied, 0}} {
		t.Run(string(tc.state), func(t *testing.T) {
			r := sim.RobotaxiReading{ID: "v-00001", Time: time.Unix(42, 0), Lat: 40.7, Lon: -74, SpeedKph: 30, State: tc.state, BatteryPct: tc.battery}
			b, err := proto.Marshal(ridePosition("nyc-123", r))
			if err != nil {
				t.Fatal(err)
			}
			var got fleetpulsev1.Position
			if err := proto.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			if got.VehicleId != "nyc-123-v-00001" || !got.EventTime.AsTime().Equal(r.Time) || got.Lat != r.Lat || got.Lon != r.Lon || got.SpeedKph != 30 || got.FuelPct != 0 || got.BatteryPct == nil || *got.BatteryPct != float32(tc.battery) || got.GetRideState() != string(tc.state) {
				t.Fatal(got.String())
			}
		})
	}
}

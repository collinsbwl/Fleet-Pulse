package main

import (
	"encoding/json"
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

func TestCheckFault(t *testing.T) {
	for _, tc := range []struct {
		fault    sim.Fault
		robotaxi bool
		ticks    int
		ok       bool
	}{
		{sim.NoFault, false, 1, true}, {sim.NoFault, true, 1, true},
		{sim.FaultBattery, true, 1, true}, {sim.FaultBattery, false, 300, false},
		{sim.FaultGPS, true, 181, true}, {sim.FaultGPS, true, 180, false},
		{"brakes", true, 300, false},
	} {
		if err := checkFault(tc.fault, tc.robotaxi, tc.ticks); (err == nil) != tc.ok {
			t.Errorf("%+v: got %v", tc, err)
		}
	}
}

func TestAnswerKey(t *testing.T) {
	for fault, want := range map[sim.Fault]string{
		sim.FaultGPS:     `{"run_id":"nyc-1","fault":"gps","vehicle_ids":["nyc-1-v-00002"],"freeze_start_tick":120,"freeze_end_tick_exclusive":180}`,
		sim.FaultBattery: `{"run_id":"nyc-1","fault":"battery","vehicle_ids":["nyc-1-v-00002"]}`,
	} {
		got, err := json.Marshal(newAnswerKey("nyc-1", fault, []string{"v-00002"}))
		if err != nil || string(got) != want {
			t.Errorf("got %s, %v, want %s", got, err, want)
		}
	}
}

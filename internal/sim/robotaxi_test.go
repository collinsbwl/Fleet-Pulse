package sim

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

const testRide = "2,1,2,99,40.75,-74,40.76,-74\n"

func testFleet(t *testing.T, rows string, n int) *RobotaxiFleet {
	t.Helper()
	f, err := NewRobotaxiFleet(t.Context(), strings.NewReader(demandHeader+"\n"+rows), n, 38, time.Unix(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestRobotaxiTrip(t *testing.T) {
	f := testFleet(t, testRide, 1)
	origin := point{40.75, -74}
	f.cars[0].pos = origin
	f.pending[0].pickup = point{origin.lat + 0.25/kmPerDegLat, -74}
	f.pending[0].dropoff = point{origin.lat + 1/kmPerDegLat, -74}
	for _, tc := range []struct {
		second    int
		state     RideState
		speed, km float64
	}{
		{0, Idle, 0, 0}, {1, Idle, 0, 0}, {2, ToPickup, 30, 0},
		{31, ToPickup, 30, 29.0 / 120}, {32, Occupied, 30, 0.25},
		{121, Occupied, 30, 119.0 / 120}, {122, Idle, 0, 1}, {180, Idle, 0, 1},
	} {
		for f.second < tc.second {
			f.Step()
		}
		r := f.Step()[0]
		if r.ID != "v-00001" || !r.Time.Equal(time.Unix(int64(tc.second), 0)) ||
			r.State != tc.state || r.SpeedKph != tc.speed || r.Lon != origin.lon ||
			math.Abs(r.Lat-origin.lat-tc.km/kmPerDegLat) > 1e-10 ||
			math.Abs(r.BatteryPct-(80-0.5*tc.km)) > 1e-8 {
			t.Fatalf("at %ds got %+v, want %+v", tc.second, r, tc)
		}
	}
}

func TestRobotaxiDispatch(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second float64
		want          string
	}{
		{"nearest", 40.77, 40.751, "v-00002"},
		{"tie by ID", 40.751, 40.751, "v-00001"},
		{"already at pickup", 40.75, 40.751, "v-00001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testFleet(t, testRide, 2)
			f.cars[0].pos.lat = tc.first
			f.cars[1].pos.lat = tc.second
			slices.Reverse(f.cars)
			f.Step()
			f.Step()
			for _, r := range f.Step() {
				want := Idle
				if r.ID == tc.want {
					want = ToPickup
					if r.Lat == 40.75 {
						want = Occupied
					}
				}
				if r.State != want {
					t.Errorf("got %+v, want %s", r, want)
				}
			}
		})
	}
}

func TestRobotaxiQueue(t *testing.T) {
	f := testFleet(t, strings.Repeat(testRide, 3), 1)
	// Three trips arrive together. The second has a half-tick pickup leg.
	p := point{40.75, -74}
	at := func(ticks float64) point { return point{p.lat + ticks/120/kmPerDegLat, p.lon} }
	f.pending[0] = request{2, p, at(2)}
	f.pending[1] = request{2, at(2.5), at(4.25)}
	f.pending[2] = request{2, at(4.25), at(7)}
	for sec, want := range []int{3, 3, 2, 2, 1, 1, 1, 0} {
		r := f.Step()[0]
		if len(f.pending) != want {
			t.Fatalf("second %d: %d pending, want %d", sec, len(f.pending), want)
		}
		if sec == 5 && (r.State != Occupied || math.Abs(r.Lat-at(3).lat) > 1e-10) {
			t.Fatalf("pickup: %+v", r)
		}
		if sec == 7 && (r.Lat != at(4.25).lat || math.Abs(r.BatteryPct-(80-4.25/240)) > 1e-8) {
			t.Fatalf("dropoff: %+v", r)
		}
	}
}

func TestRobotaxiRepeatable(t *testing.T) {
	rows := testRide + "5,2,3,1,40.76,-74,40.77,-74\n"
	a, b := testFleet(t, rows, 10), testFleet(t, rows, 10)
	for sec := 0; sec < 400; sec++ {
		x, y := a.Step(), b.Step()
		if len(x) != 10 || !slices.Equal(x, y) {
			t.Fatalf("different or missing readings at %ds", sec)
		}
	}
}

func TestRobotaxiFaults(t *testing.T) {
	// Enough simultaneous 2.2 km rides that every car drives through the window.
	rows := strings.Repeat("0,1,2,99,40.75,-74,40.77,-74\n", 20)
	for _, tc := range []struct {
		fault Fault
		cars  int
		want  int
	}{{FaultGPS, 20, 2}, {FaultBattery, 20, 2}, {FaultGPS, 1, 1}, {FaultBattery, 19, 1}} {
		t.Run(fmt.Sprintf("%s/%d", tc.fault, tc.cars), func(t *testing.T) {
			healthy, faulty, repeat := testFleet(t, rows, tc.cars), testFleet(t, rows, tc.cars), testFleet(t, rows, tc.cars)
			ids, err := faulty.Inject(tc.fault, 38)
			if err != nil {
				t.Fatal(err)
			}
			again, err := repeat.Inject(tc.fault, 38)
			if err != nil {
				t.Fatal(err)
			}
			if len(ids) != tc.want || !slices.Equal(ids, again) {
				t.Fatalf("chose %v then %v, want %d cars", ids, again, tc.want)
			}
			frozenAt := map[string]RobotaxiReading{}
			for sec := range 240 {
				h, got := healthy.Step(), faulty.Step()
				if !slices.Equal(got, repeat.Step()) {
					t.Fatalf("same seed differs at %ds", sec)
				}
				for i, want := range h {
					if sec == FreezeStart {
						frozenAt[want.ID] = want
					}
					if slices.Contains(ids, want.ID) {
						switch {
						case tc.fault == FaultBattery:
							if math.Abs((80-got[i].BatteryPct)-2*(80-want.BatteryPct)) > 1e-8 {
								t.Fatalf("%s at %ds: battery %v, healthy %v", want.ID, sec, got[i].BatteryPct, want.BatteryPct)
							}
							want.BatteryPct = got[i].BatteryPct
						case sec >= FreezeStart && sec < FreezeEnd:
							if want.SpeedKph == 0 || sec > FreezeStart && want.Lat == frozenAt[want.ID].Lat {
								t.Fatalf("%s is not really moving at %ds", want.ID, sec)
							}
							want.Lat, want.Lon = frozenAt[want.ID].Lat, frozenAt[want.ID].Lon
						}
					}
					// Everything else, including recovery at FreezeEnd, matches the healthy run.
					if got[i] != want {
						t.Fatalf("at %ds got %+v, want %+v", sec, got[i], want)
					}
				}
			}
		})
	}
}

func TestRobotaxiInjectRejects(t *testing.T) {
	f := testFleet(t, testRide, 1)
	for _, fault := range []Fault{NoFault, "brakes"} {
		if _, err := f.Inject(fault, 38); err == nil {
			t.Errorf("accepted fault %q", fault)
		}
	}
	f.Step()
	if _, err := f.Inject(FaultGPS, 38); err == nil {
		t.Error("accepted a fault after the replay started")
	}
}

func TestRobotaxiRejectInvalid(t *testing.T) {
	for name, rows := range map[string]string{
		"empty": "", "short": "1,2\n", "negative": "-" + testRide,
		"unsorted":      testRide + "1" + testRide[1:],
		"NaN":           strings.Replace(testRide, "40.75", "NaN", 1),
		"same point":    strings.Replace(testRide, "40.75", "40.76", 1),
		"bad longitude": strings.Replace(testRide, "-74", "bad", 1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewRobotaxiFleet(t.Context(), strings.NewReader(demandHeader+"\n"+rows), 1, 38, time.Time{})
			if err == nil {
				t.Fatal("accepted invalid demand")
			}
		})
	}
}

func TestRobotaxiNYCReplay(t *testing.T) {
	src, err := os.Open("../../tmp/nyc/requests.csv")
	if os.IsNotExist(err) {
		t.Skip("generate T38 demand to run the NYC replay")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	f, err := NewRobotaxiFleet(t.Context(), src, 1000, 38, time.Unix(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(f.pending) != 1000 {
		t.Fatalf("got %d requests", len(f.pending))
	}
	var occupied, pickup int
	for sec := 0; sec < 3600; sec++ {
		rows := f.Step()
		if len(rows) != 1000 {
			t.Fatalf("got %d readings at %ds", len(rows), sec)
		}
		for _, r := range rows {
			switch r.State {
			case Occupied:
				occupied++
			case ToPickup:
				pickup++
			case Idle:
			default:
				t.Fatalf("invalid state %q", r.State)
			}
		}
	}
	if len(f.pending) != 0 || occupied == 0 || pickup == 0 {
		t.Fatalf("pending=%d occupied=%d pickup=%d", len(f.pending), occupied, pickup)
	}
	t.Logf("1,000 cars, 3,600,000 readings, 1,000 assigned, %d occupied and %d pickup vehicle-seconds", occupied, pickup)
}

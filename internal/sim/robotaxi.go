package sim

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

type RideState string

const (
	Idle            RideState = "idle"
	ToPickup        RideState = "to_pickup"
	Occupied        RideState = "occupied"
	rideSpeedKph              = 30.0
	batteryPctPerKm           = 0.5
)

// Fault is a problem injected into some cars. It never changes movement or
// dispatch, so a faulty run stays comparable with a healthy one.
type Fault string

const (
	NoFault      Fault = ""
	FaultGPS     Fault = "gps"     // report fixed coordinates during the freeze window
	FaultBattery Fault = "battery" // drain at twice the normal rate all run

	// Readings in [FreezeStart, FreezeEnd) repeat the position at FreezeStart.
	FreezeStart = 120
	FreezeEnd   = 180

	batteryFaultFactor = 2
)

type RobotaxiReading struct {
	ID         string
	Time       time.Time
	Lat, Lon   float64
	SpeedKph   float64
	State      RideState
	BatteryPct float64
}

type point struct{ lat, lon float64 }

// Use a fixed longitude scale across Manhattan so straight legs stay linear.
func (p point) kmTo(q point) float64 {
	return kmPerDegLat * math.Hypot(q.lat-p.lat, (q.lon-p.lon)*math.Cos(40.78*math.Pi/180))
}

type request struct {
	offset          int
	pickup, dropoff point
}

type robotaxi struct {
	id      string
	pos     point
	state   RideState
	battery float64
	ride    request
	fault   Fault
	frozen  point
}

// RobotaxiFleet owns its clock. One caller steps every car together.
type RobotaxiFleet struct {
	cars    []robotaxi
	pending []request // FIFO including future arrivals
	start   time.Time
	second  int
}

const demandHeader = "offset_s,pickup_zone,dropoff_zone,reported_km,pickup_lat,pickup_lon,dropoff_lat,dropoff_lon"

// NewRobotaxiFleet reads the ordered T38 CSV and samples starting locations
// from pickup points. The caller owns the reader and supplies the replay epoch.
func NewRobotaxiFleet(ctx context.Context, src io.Reader, n int, seed uint64, start time.Time) (*RobotaxiFleet, error) {
	if n < 1 {
		return nil, fmt.Errorf("robotaxi fleet needs at least one car")
	}
	r := csv.NewReader(src)
	header, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("read demand header: %w", err)
	}
	if len(header) != 8 || strings.Join(header, ",") != demandHeader {
		return nil, fmt.Errorf("unexpected demand header, want %s", demandHeader)
	}
	f := &RobotaxiFleet{start: start}
	for row := 2; ; row++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("load requests: %w", err)
		}
		fields, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read request %d: %w", row, err)
		}
		offset, err := strconv.Atoi(fields[0])
		if err != nil {
			return nil, fmt.Errorf("request %d offset: %w", row, err)
		}
		if offset < 0 || (len(f.pending) > 0 && offset < f.pending[len(f.pending)-1].offset) {
			return nil, fmt.Errorf("request %d: negative or decreasing offset", row)
		}
		// Zone IDs and historical road distance do not determine simulated movement.
		var coords [4]float64
		for i, field := range fields[4:] {
			v, err := strconv.ParseFloat(field, 64)
			if err != nil {
				return nil, fmt.Errorf("request %d %s: %w", row, header[i+4], err)
			}
			coords[i] = v
		}
		pu, drop := point{coords[0], coords[1]}, point{coords[2], coords[3]}
		manhattan := BBox{40.67, -74.06, 40.90, -73.90}
		if !manhattan.Contains(pu.lat, pu.lon) || !manhattan.Contains(drop.lat, drop.lon) || pu == drop {
			return nil, fmt.Errorf("request %d: expected distinct Manhattan points", row)
		}
		f.pending = append(f.pending, request{offset, pu, drop})
	}
	if len(f.pending) == 0 {
		return nil, fmt.Errorf("no ride requests")
	}
	rng := rand.New(rand.NewPCG(seed, 0))
	f.cars = make([]robotaxi, n)
	for i := range f.cars {
		f.cars[i] = robotaxi{id: fmt.Sprintf("v-%05d", i+1), pos: f.pending[rng.IntN(len(f.pending))].pickup, state: Idle, battery: 80}
	}
	return f, nil
}

// Inject gives 10% of cars (at least one) the fault and returns their IDs in
// order. Call it before the first Step. It uses its own random stream so the
// seed still gives the same starts, and may pick cars that never move.
func (f *RobotaxiFleet) Inject(fault Fault, seed uint64) ([]string, error) {
	if fault != FaultGPS && fault != FaultBattery {
		return nil, fmt.Errorf("unknown fault %q, want %s or %s", fault, FaultGPS, FaultBattery)
	}
	if f.second != 0 {
		return nil, fmt.Errorf("inject %s fault: replay already started", fault)
	}
	chosen := rand.New(rand.NewPCG(seed, 1)).Perm(len(f.cars))[:max(1, len(f.cars)/10)]
	ids := make([]string, len(chosen))
	for i, car := range chosen {
		f.cars[car].fault = fault
		ids[i] = f.cars[car].id
	}
	slices.Sort(ids)
	return ids, nil
}

func (f *RobotaxiFleet) dispatch() {
	for len(f.pending) > 0 && f.pending[0].offset <= f.second {
		ride := f.pending[0]
		var best *robotaxi
		nearest := math.Inf(1)
		for i := range f.cars {
			c := &f.cars[i]
			if c.state != Idle {
				continue
			}
			d := c.pos.kmTo(ride.pickup)
			if best == nil || d < nearest || (d == nearest && c.id < best.id) {
				best, nearest = c, d
			}
		}
		if best == nil {
			return
		}
		best.ride = ride
		best.state = ToPickup
		if nearest == 0 {
			best.state = Occupied
		}
		f.pending = f.pending[1:]
	}
}

// Step returns a snapshot at the start of this second, after dispatch.
// The first call emits offset zero. Speed and state describe the next interval.
func (f *RobotaxiFleet) Step() []RobotaxiReading {
	f.dispatch()
	now := f.start.Add(time.Duration(f.second) * time.Second)
	out := make([]RobotaxiReading, len(f.cars))
	for i := range f.cars {
		c := &f.cars[i]
		out[i] = RobotaxiReading{ID: c.id, Time: now, Lat: c.pos.lat, Lon: c.pos.lon, State: c.state, BatteryPct: c.battery}
		if c.fault == FaultGPS && f.second >= FreezeStart && f.second < FreezeEnd {
			if f.second == FreezeStart {
				c.frozen = c.pos
			}
			out[i].Lat, out[i].Lon = c.frozen.lat, c.frozen.lon
		}
		if c.state != Idle {
			out[i].SpeedKph = rideSpeedKph
			c.advance()
		}
	}
	f.second++
	return out
}

// Carry unused travel across pickup within the same second. At drop-off
// charge only for distance actually driven and wait for the next dispatch.
func (c *robotaxi) advance() {
	left := rideSpeedKph / 3600
	drain := batteryPctPerKm
	if c.fault == FaultBattery {
		drain *= batteryFaultFactor
	}
	for left > 0 && c.state != Idle {
		target := c.ride.dropoff
		if c.state == ToPickup {
			target = c.ride.pickup
		}
		d := c.pos.kmTo(target)
		c.battery -= math.Min(left, d) * drain
		if d > left+1e-9 { // tolerate coordinate rounding at the endpoint
			c.pos.lat += (target.lat - c.pos.lat) * left / d
			c.pos.lon += (target.lon - c.pos.lon) * left / d
			return
		}
		c.pos = target
		left -= d
		if c.state == ToPickup {
			c.state = Occupied
		} else {
			c.state = Idle
		}
	}
}

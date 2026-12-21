package store

import (
	"context"
	"fmt"
	"time"
)

// FleetReport covers up to five minutes ending at the run's newest stored tick.
type FleetReport struct {
	Run        string                `json:"run"`
	Start      time.Time             `json:"start"`
	End        time.Time             `json:"end"`
	Samples    int                   `json:"samples"`
	Occupied   int                   `json:"occupied"`
	EmptyKM    float64               `json:"empty_km"`
	OccupiedKM float64               `json:"occupied_km"`
	DelayMS    float64               `json:"delay_ms"`
	Cars       map[string]*CarReport `json:"cars"`
	Buckets    []Bucket              `json:"buckets"`
	Incidents  []Incident            `json:"incidents"`
}

type Bucket struct {
	Samples  int `json:"samples"`
	Occupied int `json:"occupied"`
	Pickup   int `json:"pickup"`
}

type CarReport struct {
	Samples   int        `json:"samples"`
	Battery   []*float64 `json:"battery"`
	KM        float64    `json:"km"`
	Drain     float64    `json:"drain"`
	LongestKM float64    `json:"longest_km"`
}
type Incident struct {
	ID    string    `json:"id"`
	Kind  string    `json:"kind"`
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Value float64   `json:"value"`
}

type sample struct {
	id, state                       string
	at                              time.Time
	lat, lon, speed, battery, delay float64
}

// Ordered input lets us retain only one car's current driving interval.
type tracker struct {
	prev                 sample
	frozen, driveStart   time.Time
	km, startBattery     float64
	gpsIndex, drainIndex int
}

func (r *FleetReport) add(t *tracker, v sample) {
	c := r.Cars[v.id]
	if c == nil {
		c = &CarReport{Battery: make([]*float64, len(r.Buckets))}
		r.Cars[v.id] = c
		*t = tracker{gpsIndex: -1, drainIndex: -1}
	}
	i := int(v.at.Sub(r.Start) / (10 * time.Second))
	b := &r.Buckets[i]
	battery := v.battery
	c.Battery[i] = &battery
	b.Samples++
	c.Samples++
	r.Samples++
	r.DelayMS += v.delay
	switch v.state {
	case "occupied":
		r.Occupied++
		b.Occupied++
		r.OccupiedKM += v.speed / 3600
	case "to_pickup":
		b.Pickup++
		r.EmptyKM += v.speed / 3600
	}
	p := t.prev
	consecutive := p.id == v.id && v.at.Sub(p.at) == time.Second
	if consecutive && p.speed > 10 && v.speed > 10 && p.lat == v.lat && p.lon == v.lon {
		if t.frozen.IsZero() {
			t.frozen = p.at
		}
		seconds := v.at.Sub(t.frozen).Seconds()
		if seconds >= 10 {
			r.flag(&t.gpsIndex, Incident{v.id, "gps", t.frozen, v.at, seconds})
		}
	} else {
		t.frozen = time.Time{}
		t.gpsIndex = -1
	}
	if consecutive && p.speed > 0 {
		if t.km == 0 {
			t.driveStart = p.at
			t.startBattery = p.battery
		}
		km := p.speed / 3600
		t.km += km
		c.KM += km
		c.Drain += p.battery - v.battery
		c.LongestKM = max(c.LongestKM, t.km)
		if t.km >= 1-1e-9 {
			rate := (t.startBattery - v.battery) / t.km
			if rate > 0.75+1e-9 {
				r.flag(&t.drainIndex, Incident{v.id, "battery", t.driveStart, v.at, rate})
			}
		}
	} else {
		t.km = 0
		t.drainIndex = -1
	}
	t.prev = v
}

// Extend a single incident while its condition persists.
func (r *FleetReport) flag(index *int, incident Incident) {
	if *index < 0 {
		*index = len(r.Incidents)
		r.Incidents = append(r.Incidents, incident)
		return
	}
	r.Incidents[*index] = incident
}

func (s *Store) FleetReport(ctx context.Context, run string) (FleetReport, error) {
	r := FleetReport{Run: run, Cars: map[string]*CarReport{}, Incidents: []Incident{}}
	// Restrict both the window and rows to this run. Use latest to find the
	// endpoint without scanning all past trips for each dashboard refresh.
	rows, err := s.pool.Query(ctx, `
 WITH window_end AS (
   SELECT max(event_ts) AS last FROM vehicles_latest WHERE vehicle_id LIKE $1
 )
 SELECT vehicle_id,event_ts,ride_state,lat,lon,speed_kph,battery_pct,
        extract(epoch FROM ingested_at-event_ts)::float8*1000,
        min(event_ts) OVER (),last
 FROM positions_history CROSS JOIN window_end
 WHERE vehicle_id LIKE $1 AND event_ts > last-interval '300 seconds'
   AND event_ts <= last AND ride_state IS NOT NULL AND battery_pct IS NOT NULL
 ORDER BY vehicle_id,event_ts`, run+"-v-%")
	if err != nil {
		return r, fmt.Errorf("query fleet history: %w", err)
	}
	defer rows.Close()
	var t tracker
	for rows.Next() {
		var v sample
		var first, last time.Time
		if err := rows.Scan(&v.id, &v.at, &v.state, &v.lat, &v.lon, &v.speed, &v.battery, &v.delay, &first, &last); err != nil {
			return r, fmt.Errorf("scan fleet history: %w", err)
		}
		if r.Samples == 0 {
			r.Start = first.UTC()
			r.End = last.UTC()
			r.Buckets = make([]Bucket, 1+int(last.Sub(first)/(10*time.Second)))
		}
		r.add(&t, v)
	}
	if err := rows.Err(); err != nil {
		return r, fmt.Errorf("read fleet history: %w", err)
	}
	if r.Samples > 0 {
		r.DelayMS /= float64(r.Samples)
	}
	return r, nil
}

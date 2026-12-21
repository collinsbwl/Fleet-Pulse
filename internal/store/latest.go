package store

import (
	"context"
	"fmt"
	"time"
)

// Vehicle is one row of vehicles_latest: a vehicle's most recent reading.
type Vehicle struct {
	ID          string
	EventTime   time.Time // when the vehicle took the reading
	Lat, Lon    float64
	SpeedKph    float32
	FuelPct     float32
	EngineTempC float32
	RideState   *string
	BatteryPct  *float32
}

// Latest returns every vehicle's most recent reading, ordered by ID so the
// result is stable between calls. It returns an empty, non-nil slice when there
// are no vehicles. It is the map's first load, before WebSocket updates take over.
func (s *Store) Latest(ctx context.Context) ([]Vehicle, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT vehicle_id, event_ts, v.lat, v.lon, v.speed_kph, v.fuel_pct, v.engine_temp_c,
               h.ride_state, h.battery_pct
        FROM vehicles_latest v
        LEFT JOIN positions_history h USING (vehicle_id, event_ts)
		ORDER BY vehicle_id`)
	if err != nil {
		return nil, fmt.Errorf("querying vehicles_latest: %w", err)
	}
	defer rows.Close()

	vehicles := []Vehicle{}
	for rows.Next() {
		var v Vehicle
		if err := rows.Scan(&v.ID, &v.EventTime, &v.Lat, &v.Lon, &v.SpeedKph, &v.FuelPct, &v.EngineTempC, &v.RideState, &v.BatteryPct); err != nil {
			return nil, fmt.Errorf("reading a vehicles_latest row: %w", err)
		}
		v.EventTime = v.EventTime.UTC()
		vehicles = append(vehicles, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading vehicles_latest: %w", err)
	}
	return vehicles, nil
}

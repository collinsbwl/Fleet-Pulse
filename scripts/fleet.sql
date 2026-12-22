-- psql quotes run_id as a literal. Include the delimiter so nyc-12 cannot
-- select nyc-123. Keep timestamps in UTC regardless of the session timezone.
SET TIME ZONE 'UTC';
COPY (
    SELECT vehicle_id, event_ts, ride_state, lat, lon, speed_kph, battery_pct,
           extract(epoch FROM ingested_at - event_ts) * 1000 AS delay_ms
    FROM positions_history
    WHERE starts_with(vehicle_id, :'run_id' || '-v-')
    ORDER BY vehicle_id, event_ts
) TO STDOUT WITH (FORMAT csv, HEADER);

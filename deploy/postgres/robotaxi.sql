-- Apply once to an existing fleet database before starting the new server.
ALTER TABLE positions_history
    ADD COLUMN IF NOT EXISTS ride_state text,
    ADD COLUMN IF NOT EXISTS battery_pct real;

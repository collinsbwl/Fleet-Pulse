# Runbook: Postgres down or unresponsive

**Alerts:** `PipelineStalled` (page). Later, possibly `FreshnessBurnRateTicket` once the backlog is written late.

## What you see
- `/readyz` returns 503 naming `postgres` within about 2 s; `/healthz` stays 200 (by design, so the server isn't restarted).
- Server logs: `write failed; retrying the same batch` with `context deadline exceeded`, repeating with backoff (1 s doubling to 10 s).
- Pipeline dashboard: written rate drops to 0, `sum(fleet_consumer_lag)` climbs by about 100 per second (one per vehicle), `fleet_batch_write_errors_total` rises.
- The map freezes (positions are pushed only after they are saved). `GET /vehicles` returns 500.

## Check
1. Is the container up and unpaused? `docker ps --filter name=postgres` (look for `Paused` or `unhealthy`).
2. Does it answer? `make psql`, then `SELECT 1;`. A hang means paused, overloaded or out of connections; an error names the cause.
3. Is the server the only thing affected? `curl -s localhost:8080/readyz` names every failing dependency.

## Mitigate
- Paused or stopped: `docker compose -f deploy/docker-compose.yml --env-file .env unpause postgres` (or `start postgres`).
- Running but stuck: check its log (`docker compose ... logs --tail 50 postgres`) for disk full or crash recovery before restarting it.
- Do **not** restart the server. It holds the failing batch, retries it forever and commits nothing to Kafka until the write succeeds, so no data is lost while Postgres is down.

## Verify recovery
- `/readyz` back to 200, `PipelineStalled` resolved.
- Lag falls back to its normal few hundred. Draining a 2-minute backlog (about 120k records) took about 4 minutes in the drill, and writes were slowed by timeouts while it drained.
- The freshness SLO burns while the backlog is written (every queued position is late). Check the remaining budget on the SLO dashboard afterwards.
- Optional loss check: stop the simulator, wait for lag 0, compare the `sent` count in its `simulator stopped` log line with `SELECT count(*) FROM positions_history WHERE event_ts >= '<simulator start time>'`.

Drill result: [postmortem](../postmortems/postgres-down.md).

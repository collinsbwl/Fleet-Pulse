# Runbook: Redpanda down

**Alerts:** `PipelineStalled` (page). No SLO alert is expected: readings that never reach the broker are never written, so freshness has nothing late to count.

## What you see
- `/readyz` returns 503 naming `redpanda`; `/healthz` stays 200.
- Server logs: `fetch problem` and `commit failed; records will be redelivered` with `connection refused` (broker stopped) or `i/o timeout` (broker frozen); `consumer lag lookup failed`.
- Simulator: produced rate drops to 0 once its producer buffer fills; `fleet_produce_errors_total` stays 0 (it blocks, it doesn't fail).
- Pipeline dashboard: written rate 0, and **the lag series disappears** (lag is looked up from the broker, so there is nothing to report). No lag is not the same as zero lag.
- The map freezes.

## Check
1. `docker ps --filter name=redpanda`: stopped, restarting or unhealthy?
2. `docker compose -f deploy/docker-compose.yml --env-file .env logs --tail 50 redpanda` for out-of-disk or crash messages.
3. Redpanda Console (http://localhost:8081) loads only if the broker answers.

## Mitigate
- Stopped: `docker compose -f deploy/docker-compose.yml --env-file .env start redpanda`.
- Do **not** restart the server or simulator. Both reconnect on their own once the broker is back; in the drill neither restarted.
- If the volume was lost (`make down`, disk failure), the topic is gone: run `make topics` to recreate it. The server's group then starts from the oldest record.

## Verify recovery
- `/readyz` 200 and `PipelineStalled` resolved within about a minute of the broker returning.
- Produced and written rates back to about 1,000/s, lag series back at a few hundred.

## Data impact
Readings generated while the broker is down are mostly not recorded. The simulator's producer blocks when its buffer fills, which stops the vehicles, so those readings are never created: a 2-minute outage left 11,304 of 120,000 expected rows. Nothing the broker had accepted was lost. Real devices would need their own local buffer to fill that gap.

Drill result: [postmortem](../postmortems/redpanda-down.md).

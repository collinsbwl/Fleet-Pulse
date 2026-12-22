# Runbook: slow pipeline (positions late, but still flowing)

**Alerts:** `FreshnessBurnRatePage` / `FreshnessBurnRateTicket`. `PipelineStalled` does not fire: writes continue, just too slowly.

## What you see
- Freshness p50 and p99 climb to the top of the histogram (10 s) and stay there.
- Written rate below the produced rate, so `sum(fleet_consumer_lag)` grows steadily (by about 667/s in the drill).
- `/readyz` 200: every dependency answers.
- The map keeps moving, but shows positions from seconds to minutes ago.

## Check
1. Is a delay switched on? `docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' fleet-pulse-server-1 | grep INJECT_DELAY_MS`. Anything but 0 is a drill left running.
2. Is the write slow? Batch write p99 on the Pipeline dashboard. Seconds rather than milliseconds means Postgres: see [postgres-down.md](postgres-down.md).
3. Is it volume? Produced rate well above the usual 100/s (one reading per vehicle per second) means the server is overloaded; see the capacity report.
4. Open a freshness exemplar to see one slow position's trace: Kafka wait, write, or push.

## Mitigate
- Drill delay left on: `docker compose -f deploy/docker-compose.yml --env-file .env up -d --no-deps --force-recreate server` (without the variable).
- Slow Postgres: as in [postgres-down.md](postgres-down.md).
- Overload: no automatic degradation exists yet. Reduce the load, or add a second server instance (the topic has 6 partitions).

## Verify recovery
- Lag back to a few hundred: a 172k backlog drained in about 30 s once the delay was removed.
- Freshness p50 back under 0.2 s. Budget used shows on the SLO dashboard.

Drill result: [postmortem](../postmortems/latency.md).

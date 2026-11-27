# Runbook: availability (map loads or live-feed connections failing)

**Alerts:** `AvailabilityBurnRatePage`, `AvailabilityBurnRateTicket`.

**SLO:** 99.5% of `GET /vehicles` requests and WebSocket connections succeed, over 7 days. Bad: a 5xx from `GET /vehicles`, or a WebSocket closed by server shutdown. Rejected handshakes and 4xx are client errors and don't count.

## What it usually is
- **`GET /vehicles` 500s:** it reads `vehicles_latest` from Postgres, so this almost always means Postgres is down or slow. Check `curl -s localhost:8080/readyz` and follow [postgres-down.md](postgres-down.md). The server log has the cause (`loading vehicles failed`); the response body is a generic 500 on purpose.
- **WebSockets closed by shutdown:** the server restarted or was stopped. A burst at one moment is a deploy or restart; repeated bursts mean it is crash-looping: see [consumer-down.md](consumer-down.md).

## Check
1. Service health dashboard: 5xx rate by route and WebSocket upgrades by result.
2. `docker ps --filter name=server`: restarts and uptime.
3. Server log: `docker compose -f deploy/docker-compose.yml --env-file .env logs --tail 100 server`.

## Note
With no browser open and nothing calling the API, this SLO has no data and can't alert. The drills ran with no browser, so none of them exercised it; a real outage with users connected would.

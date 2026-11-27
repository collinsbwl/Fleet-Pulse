# Runbook: server (consumer) down or crash-looping

**Alerts:** `PipelineStalled` (page) if writes stop for over about a minute; freshness burn-rate alerts once the backlog lands late.

## What you see
- `/readyz` and `/healthz` don't answer (curl gives code `000`). Prometheus `up{job="server"}` is 0 and every server metric goes blank, lag included.
- The map page shows "reconnecting"; browsers were dropped without a clean close.
- After a restart: the server logs `server starting`, then **nothing is written for up to about 45 s**, then a burst while the backlog drains.

## Check
1. `docker ps -a --filter name=server`: exited, restarting, or up?
2. `docker inspect -f '{{.State.ExitCode}} {{.RestartCount}} {{.State.OOMKilled}}' fleet-pulse-server-1`: exit code, restarts, out of memory.
3. `docker compose -f deploy/docker-compose.yml --env-file .env logs --tail 100 server`: the last lines before it died; a config error names every invalid variable.

## Mitigate
- Exited and not restarting: `docker compose -f deploy/docker-compose.yml --env-file .env start server`. The restart policy (`unless-stopped`) restarts it after a real crash, but not after `docker kill` or `docker stop`.
- Crash-looping: fix the cause from the log (config, unreachable dependency at startup) before restarting again.
- Nothing is lost while it is down: offsets are committed only after a batch is written, so the new process re-reads from the last commit and duplicates are skipped by the history key.

## Verify recovery
- `/readyz` 200, `up{job="server"}` 1.
- Expect the ~45 s pause after start before writes resume: the consumer group waits for the dead member's session (franz-go's default 45 s session timeout) before handing its partitions to the new one. A clean stop (`docker compose stop`) doesn't have this pause because the old member leaves the group.
- Lag drains to a few hundred within about 10 s of writes resuming (43k drained in the drill).

Drill result: [postmortem](../postmortems/consumer-down.md).

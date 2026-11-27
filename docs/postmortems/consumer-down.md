# Postmortem: consumer kill drill

**Date:** 2026-11-27 · **Type:** planned drill · **Result:** [docs/drills/consumer-2026-11-27.json](../drills/consumer-2026-11-27.json)

## Summary
The server, the only consumer, was killed with SIGKILL (`docker compose kill server`, so no clean leave from the consumer group) and started again 10 s later, standing in for a supervisor restart. It was ready 2 s after starting, but wrote nothing for another ~36 s: the consumer group waited out the dead member's 45 s session timeout. Writes stopped for about 48 s in total, lag peaked at 43,032 and drained in a single burst. `/readyz` saw it at once; `PipelineStalled` did **not** fire, because the stall was shorter than its ~60 s threshold. `FreshnessBurnRateTicket` fired, but only because the ticket windows were already at the threshold from the degraded baseline.

| Measure | Value |
| --- | --- |
| Time to detect (`/readyz` no answer) | < 1 s |
| Time to detect (`PipelineStalled` page) | not fired (stall ~48 s, alert needs ~60 s) |
| SLO alert | `FreshnessBurnRateTicket` at 54 s, see "Detection" |
| Time to recover | ~48 s from kill to writes resuming; lag back to normal ~10 s later; 63 s after the restart by the harness's lag rule |
| Peak lag | 43,032 records |
| Data lost | none expected (at-least-once; not counted this run) |

## Timeline (UTC)
- 19:23:02 `docker compose kill server`. `/readyz` stops answering at once; Prometheus marks the server down.
- 19:23:12 `docker compose start server`.
- 19:23:13.7 `server starting`. `/readyz` 200 at 19:23:14 (Postgres and Redpanda both answer).
- 19:23:14–19:23:47 The consumer joins the group and waits. The coordinator still holds the killed member, whose session expires 45 s after its last heartbeat (~19:23:47).
- ~19:23:50 Partitions assigned; writes resume, 9,567/s for a few seconds as the backlog drains.
- 19:23:56 `FreshnessBurnRateTicket` firing.
- ~19:24:00 Lag back to a few hundred.

## Detection
`/readyz` and `up{job="server"} == 0` see a dead process instantly, but nothing pages on them alone. `PipelineStalled` needs 30 s of zero writes in its rate window and then 30 s of `for`, about 60 s; this stall was ~48 s, so it never fired. That is arguably correct for a restart that heals itself in under a minute, but a server that crashes about once a minute and writes briefly between crashes would never page. (One that never writes at all would: zero writes is zero writes, however many restarts.)

The ticket alert is not a fair detection here: before the drill the 6 h and 30 m freshness windows were at 5.8% and 7.5% (threshold 6%) because of the slow Postgres writes since earlier in the run, so a few seconds of late positions tipped it over.

**`/readyz` is misleading during the rejoin.** It was 200 from 19:23:14 while nothing was written until ~19:23:50: it checks the dependencies, not whether the consumer has partitions.

## Root cause and recovery
The fault was injected. The 36 s of "ready but idle" is the Kafka group protocol: without a LeaveGroup from the old process, the coordinator waits for its session timeout before rebalancing. franz-go's default is 45 s; the server doesn't set its own.

## What went well
- The restarted server needed nothing by hand, and the 43k backlog drained in seconds.
- No restart loop, no errors on startup.

## Follow-up
- Lower the consumer session timeout (for example 10 s, with heartbeats every 3 s) through `internal/config` and rerun this drill; expected recovery ~15 s instead of ~48 s. This is the cut T29 tuning task.
- Consider an `up{job="server"} == 0 for 2m` page, or counting restarts, so a crash loop that never stalls for a full minute still pages.

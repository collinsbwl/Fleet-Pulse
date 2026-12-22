# Postmortem: Redpanda outage drill

**Date:** 2026-11-27 · **Type:** planned drill · **Result:** [docs/drills/redpanda-2026-11-27.json](../drills/redpanda-2026-11-27.json)

## Summary
Redpanda, the only broker, was stopped for 2 minutes with 1,000 vehicles reporting once a second. Both the simulator and the server reconnected on their own when it came back, with no restarts and no produce errors. Detection: `/readyz` failing at 6 s and the `PipelineStalled` page at 57 s; no SLO alert. The pipeline was flowing normally within about 20 s of the broker starting. The cost was data that was never created: the outage window holds 11,304 of the 120,000 readings the fleet would have sent.

| Measure | Value |
| --- | --- |
| Time to detect (`/readyz` 503) | 6 s (the stop command itself takes ~5 s; the harness polls after it returns) |
| Time to detect (`PipelineStalled` page) | 57 s |
| SLO alert | none |
| Time to recover | ~20 s to normal produced and written rates; 7 s by the harness's lag rule (see note) |
| Restarts needed | 0 |
| Readings recorded in the 2-minute window | 11,304 of 120,000 expected |

## Timeline (UTC)
- 19:18:53 `docker compose stop redpanda`. The server logs `connection refused` on commit and fetch at once.
- 19:18:59 `/readyz` returns 503.
- ~19:19:05 Simulator produced rate reaches 0: its producer buffer is full and every vehicle blocks.
- 19:19:50 `PipelineStalled` firing.
- 19:20:53 `docker compose start redpanda`. `/readyz` 200 a second later.
- ~19:21:10 Simulator producing 1,000/s again; the server writes a burst of about 2,000/s (records buffered in the producer) and then about 1,000/s.
- 19:21:00 onwards: lag at or under the baseline, and stays there.

## Detection
`PipelineStalled` caught it as designed: written rate 0 while the simulator was up. The SLO alerts can't: freshness measures readings that were written, and the missing readings were never produced, so to the SLO this outage looks like a quiet two minutes. The lag metric also goes blank rather than high while the broker is down, so a lag-threshold alert would have missed it too.

## Root cause and recovery
The fault was injected. Recovery needed nothing: franz-go retries the connection on both sides, the server's consumer group rejoined, and because no backlog had built up there was nothing to drain.

The data gap comes from a design choice in the simulator: when its producer buffer is full it blocks rather than drops, which slows vehicles instead of losing accepted readings. With the broker gone, that turns into "stop generating readings", so the gap is invisible to every delivery metric (`fleet_produce_errors_total` stayed 0).

**Note on recovery time:** the drill ran on a degraded baseline (Postgres writes had already slowed before the outage), and a write stall at 19:15 had pushed lag to 10,604. The harness took the last 5 minutes' maximum as its baseline, so "recovered" came almost at once. The ~20 s above is read from the produced and written rates instead. The harness now uses twice the median and refuses to start until lag is at rest.

## What went well
- Self-healing on both sides, no restarts, no produce errors, no duplicate rows.
- The stall alert fired even though lag went blank.

## Follow-up
- Decide what a gap should look like: record the outage as a known gap (for example a per-vehicle "readings missed" counter in the simulator), or buffer readings in the simulator with a bounded queue so a short broker outage costs latency instead of data. Either way, the gap should be measurable rather than silent.

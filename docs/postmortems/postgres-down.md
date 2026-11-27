# Postmortem: Postgres outage drill

**Date:** 2026-11-27 · **Type:** planned drill · **Result:** [docs/drills/postgres-2026-11-27.json](../drills/postgres-2026-11-27.json)

## Summary
Postgres was paused for 2 minutes with 1,000 vehicles reporting once a second. The pipeline stopped writing, held its place in Kafka and lost nothing: the simulator sent 2,794,559 positions since its last start and `positions_history` holds 2,794,559. The outage was detected in about 2 s by `/readyz` and in about 58 s by the `PipelineStalled` page. No SLO alert fired. Lag peaked at 126,183 and was back under its baseline 222 s after Postgres resumed.

| Measure | Value |
| --- | --- |
| Time to detect (`/readyz` 503) | ~2 s |
| Time to detect (`PipelineStalled` page) | ~58 s |
| SLO alert | none (ticket windows reached 10% over 30 m and 5.0% over 6 h, threshold 6% over both) |
| Time to recover (lag at baseline after resume) | 222 s |
| Peak lag | 126,183 records |
| Data lost | 0 rows |
| Late positions (> 2 s) in the 8 minutes around the outage | about 43% of 402k |

## Timeline (UTC)
- 18:40:03 `docker compose pause postgres`.
- 18:40:05 `/readyz` returns 503.
- 18:40:08 First `write failed; retrying the same batch` (5 s write deadline). Retries continue with backoff up to 10 s.
- 18:41:01 `PipelineStalled` firing in Prometheus and Alertmanager.
- 18:42:03 `docker compose unpause postgres`. `/readyz` 200 a second later.
- 18:42:30 Write rate spikes to about 6,000/s as the held batch and backlog go through.
- 18:43:03 onwards: 1,000-row batches start hitting the 5 s write deadline and are retried (five times by 18:45:00).
- 18:43:30–18:45:00 Prometheus has no samples from the server; at 18:44:51 the server's Kafka connections time out too, and `/readyz` fails again for a while.
- 18:44:55 `/readyz` back to 200 for good.
- 18:45:45 Lag back under the baseline of 267, and stays there.

(The harness stamped the first two signals up to 3 s early; times above are from its log. Fixed in `drill.sh` after this drill.)

## Detection
`/readyz` caught it at once but nothing pages on `/readyz`. `PipelineStalled` paged about a minute in (30 s rate window plus 30 s `for`), as designed. The freshness SLO could not see the outage while it lasted, because freshness is recorded only after a write; the late positions all landed after the resume. Even then, 2 minutes is too short to cross the page threshold (14.4% over 1 h): the 1 h error ratio peaked near 5%.

## Root cause and recovery
The fault was injected. The interesting part is the recovery: the server wrote the backlog at only a little above the incoming rate, because 1,000-row batches repeatedly timed out at 5 s while it drained. At the same time Prometheus missed scrapes and the server's broker connections timed out, which points to contention across the whole Docker VM (Postgres catching up, Redpanda serving a 126k backlog, Jaeger and the Collector exporting) rather than to Postgres alone. Nothing at rest is near the VM's 10 CPUs and 8 GB, so the cause during catch-up is not yet known.

## What went well
- At-least-once delivery held: zero rows lost, no duplicates, no restart needed.
- `/healthz` stayed 200, so nothing restarted the server mid-outage.

## Follow-up
- During the T33 + T34 load ramp, sample `docker stats` and Postgres write latency while draining a backlog, and find what slows batch writes to over 5 s after an outage. If it is Postgres, consider a longer write deadline or smaller batches while lag is high.

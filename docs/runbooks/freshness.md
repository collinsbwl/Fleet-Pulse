# Runbook: freshness (positions reaching the map late)

**Alerts:** `FreshnessBurnRatePage`, `FreshnessBurnRateTicket`, `PipelineStalled`.

**SLO:** 99% of positions reach the map within 2 s of their event time, over 7 days. Freshness is recorded once per position, right after it is written to Postgres and before it is pushed to browsers.

## Which alert, what it means
- **`PipelineStalled` (page):** nothing has been written for about a minute while there is work. The SLO can't see this yet: freshness is only recorded after a write, so an outage shows up in the SLO only once it ends. Start here.
- **`FreshnessBurnRatePage`:** more than 14.4% of positions late over both 1 h and 5 m. Something is slow or the system is draining a big backlog.
- **`FreshnessBurnRateTicket`:** more than 6% late over both 6 h and 30 m. A slow burn, or the after-effect of an outage that has already ended.

## First five minutes
1. `curl -s localhost:8080/readyz`: names the dependency that is down, if any.
   - `postgres` → [postgres-down.md](postgres-down.md)
   - `redpanda` → [redpanda-down.md](redpanda-down.md)
   - no answer at all → the server is down: [consumer-down.md](consumer-down.md)
2. Pipeline dashboard: is `sum(fleet_consumer_lag)` growing (stuck or too slow) or falling (draining after an outage)?
3. Is writing slow rather than stopped? Check batch write latency p99 and `fleet_batch_write_errors_total`.
4. Nothing down, writes fast, still late? The delay is after the write: check for `INJECT_DELAY_MS` on the server (drills only) with `docker inspect fleet-pulse-server-1 | grep INJECT`. See [latency.md](latency.md).
5. Open an exemplar on the freshness panel to see one slow position's trace in Jaeger: it shows whether the time went in Kafka, the write or the push.

## After it clears
Check budget remaining on the SLO dashboard. Under the error budget policy, more than 50% spent means reliability work comes before features.

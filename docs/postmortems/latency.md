# Postmortem: latency injection drill

**Date:** 2026-11-27 · **Type:** planned drill · **Result:** [docs/drills/latency-2026-11-27.json](../drills/latency-2026-11-27.json)

## Summary
The server was recreated with `INJECT_DELAY_MS=3000`, which sleeps 3 s after every batch write, before freshness is recorded and the batch is pushed, and was put back to normal 5 minutes later. Because the sleep blocks the pipeline loop, throughput fell to about 333 positions/s, a third of what the fleet sends, so this behaved as a slow consumer: lag grew by about 667/s to 201,286 and every position arrived late. `FreshnessBurnRatePage` fired at 295 s. Nothing else did: `/readyz` stayed 200 and `PipelineStalled` stayed quiet, both correctly. The backlog drained in about 30 s once the delay was removed.

| Measure | Value |
| --- | --- |
| Time to detect (`FreshnessBurnRatePage`) | 295 s |
| Time to detect (`/readyz`, `PipelineStalled`) | not fired (dependencies up, writes never stopped) |
| Time to recover | ~40 s from restore to lag at a few hundred (19:30:51 → ~19:31:30); 9 s by the harness's lag rule (see note) |
| Peak lag | 201,286 records |
| Freshness p50 during the delay | over 10 s (the histogram's top bucket) for the whole 5 minutes |

## Timeline (UTC)
- 19:25:51 Server recreated with `INJECT_DELAY_MS=3000` (a clean stop and start, so no 45 s group rejoin).
- ~19:26:15 Freshness p50 at the 10 s cap; lag rising steadily.
- 19:30:46 `FreshnessBurnRatePage` firing (1 h window over 14.4%, 5 m at about 100%).
- 19:30:51 Server recreated without the delay.
- ~19:31:30 Lag back to about 100; freshness p50 0.15 s.

## Detection
The SLO page is the only signal for a pipeline that is slow but not stopped, and it worked. It is not fast: on this run it took 295 s, and only that quickly because the 1 h window already stood at about 10% from earlier drills and the slow-Postgres baseline. On a clean stack with an hour of good history, 100% late positions take about 8.6 minutes to push the 1 h window past 14.4%, so a 5-minute slowdown would not have paged at all. `FreshnessBurnRateTicket` was already firing before the drill, so the harness ignored it.

## Root cause and recovery
The fault was injected. The interesting part is how a fixed per-batch delay turns into a throughput limit: batches hold at most 1,000 positions, so 3 s per batch caps the server at ~333/s no matter how fast Postgres is. Recovery is quick because the write path itself was healthy: with the delay gone, full 1,000-row batches drained 172k records at well over 5,000/s.

**Note on recovery time:** the harness took the last 5 minutes' maximum lag as its baseline, and that window included the consumer drill's 43k spike, so it called recovery almost at once. The ~40 s above comes from the lag graph. The harness now uses twice the median, and refuses to start until lag is at rest.

## Follow-up
- Add a lag-growth or "produced minus written" alert (for example written rate below 80% of produced rate for 5 minutes) so a slow pipeline pages well before the 1 h burn-rate window catches up.

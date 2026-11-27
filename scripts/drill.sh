#!/usr/bin/env bash
# Run one failure drill and record what happened as JSON.
#
#   scripts/drill.sh <name> --inject '<cmd>' --restore '<cmd>' [--hold SECONDS] [--timeout SECONDS]
#
# Steps:
#   1. Baseline: twice the median consumer lag of the last 5 minutes (at least
#      1,000), and the alerts already firing (those are ignored afterwards).
#   2. Run --inject, hold the fault for --hold seconds, then run --restore.
#   3. All along, poll /readyz and Prometheus once a second for:
#        - the first /readyz failure (not 200), its last return to 200, and how
#          many times it failed again in between,
#        - PipelineStalled firing, and any SLO burn-rate alert firing,
#        - recovery: sum(fleet_consumer_lag) at or under the baseline for 60 s
#          in a row after the restore. A missing lag series (server or broker
#          down) counts as not recovered.
#   4. Stop at recovery or after --timeout seconds past the restore, and write
#      docs/drills/<name>-<date>.json. A signal that never happened is null.
#
# Needs curl and jq. URLs come from deploy/drill.env (override with env vars).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "$ROOT/deploy/drill.env" ]]; then
  # Env vars set by the caller win over the file.
  while IFS='=' read -r key value; do
    [[ -z "$key" || "$key" == \#* ]] && continue
    [[ -z "${!key:-}" ]] && export "$key=$value"
  done <"$ROOT/deploy/drill.env"
fi
: "${PROM_URL:?PROM_URL not set (see deploy/drill.env)}"
: "${READYZ_URL:?READYZ_URL not set (see deploy/drill.env)}"

RECOVERY_HOLD=60   # seconds lag must stay at or under baseline
BASELINE_FLOOR=1000 # about one second of traffic; normal lag swings between ~30 and ~300
MIN_STACK_AGE=3600 # below this the 1 h burn-rate window fires unrealistically fast
STALL_ALERT=PipelineStalled

usage() {
  echo "usage: $0 <name> --inject '<cmd>' --restore '<cmd>' [--hold SECONDS] [--timeout SECONDS]" >&2
  exit 2
}

[[ $# -ge 1 ]] || usage
NAME="$1"; shift
[[ "$NAME" =~ ^[a-z0-9-]+$ ]] || { echo "name must be lowercase letters, digits and dashes" >&2; exit 2; }
INJECT="" RESTORE="" HOLD=120 TIMEOUT=900
while [[ $# -gt 0 ]]; do
  case "$1" in
    --inject) INJECT="$2"; shift 2 ;;
    --restore) RESTORE="$2"; shift 2 ;;
    --hold) HOLD="$2"; shift 2 ;;
    --timeout) TIMEOUT="$2"; shift 2 ;;
    *) usage ;;
  esac
done
[[ -n "$INJECT" && -n "$RESTORE" ]] || usage
[[ "$HOLD" =~ ^[0-9]+$ && "$TIMEOUT" =~ ^[0-9]+$ ]] || { echo "--hold and --timeout take whole seconds" >&2; exit 2; }
for tool in curl jq; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 1; }
done

log() { printf '%s drill=%s %s\n' "$(date -u +%H:%M:%S)" "$NAME" "$*" >&2; }

# iso EPOCH -> 2026-11-27T18:00:00Z (BSD date first, then GNU).
iso() { date -u -r "$1" +%FT%TZ 2>/dev/null || date -u -d "@$1" +%FT%TZ; }

# prom QUERY -> the first sample's value, or nothing if there is none.
prom() {
  curl -sfG --max-time 3 --data-urlencode "query=$1" "$PROM_URL/api/v1/query" |
    jq -r '.data.result[0].value[1] // empty' 2>/dev/null || true
}

# firing_alerts -> names of firing alerts, one per line, sorted and unique.
firing_alerts() {
  curl -sfG --max-time 3 --data-urlencode 'query=ALERTS{alertstate="firing"}' "$PROM_URL/api/v1/query" |
    jq -r '.data.result[].metric.alertname' 2>/dev/null | sort -u || true
}

readyz_code() { curl -s -o /dev/null -w '%{http_code}' --max-time 3 "$READYZ_URL" || true; }

# --- preflight and baseline ---------------------------------------------------
curl -sf --max-time 3 "$PROM_URL/-/ready" >/dev/null || { echo "Prometheus not reachable at $PROM_URL" >&2; exit 1; }

stack_age="$(prom 'time() - max(process_start_time_seconds{job="server"})')"
stack_age="${stack_age%.*}"
if [[ -z "$stack_age" ]]; then
  log "warning: server not scraped, stack age unknown"
elif (( stack_age < MIN_STACK_AGE )); then
  log "warning: server up only ${stack_age}s (< ${MIN_STACK_AGE}s); SLO burn-rate alerts will fire faster than they would in steady state"
fi

# Recovery threshold: twice the median lag of the last 5 minutes, and at least
# BASELINE_FLOOR. Not the maximum: one write stall or an earlier drill inside
# the window would set the bar so high that "recovered" came at once.
median="$(prom 'quantile_over_time(0.5, sum(fleet_consumer_lag)[5m:5s])')"
[[ -n "$median" ]] || { echo "no fleet_consumer_lag in Prometheus; is the stack running?" >&2; exit 1; }
median="${median%.*}"
if (( median > BASELINE_FLOOR )); then
  echo "lag is not at rest (median ${median} over the last 5 minutes); wait for the last drill to settle" >&2
  exit 1
fi
baseline=$(( median * 2 ))
(( baseline < BASELINE_FLOOR )) && baseline=$BASELINE_FLOOR
pre_firing="$(firing_alerts)"
log "baseline lag ${baseline} (median ${median}); already firing: ${pre_firing:-none}"

# --- inject, hold, restore, watch -----------------------------------------------
readyz_failed_at="" readyz_failed_code="" readyz_ok_at=""
stall_at="" slo_alert_at="" slo_alert_name="" recovered_at=""
restored_at="" under_since="" peak_lag=0
readyz_up="" readyz_flaps=0
alerts_seen=""   # "name epoch" lines, first firing after injection

injected_at="$(date +%s)"
log "inject: $INJECT"
bash -c "$INJECT" >&2 || log "warning: inject command exited non-zero"
restore_due=$(( injected_at + HOLD ))

while :; do
  now="$(date +%s)"

  if [[ -z "$restored_at" ]] && (( now >= restore_due )); then
    restored_at="$now"
    log "restore: $RESTORE"
    bash -c "$RESTORE" >&2 || log "warning: restore command exited non-zero"
    now="$(date +%s)"
  fi

  # Each signal is stamped when its answer arrives, not when the loop started:
  # a hung /readyz takes up to 3 s, which would make detection look early.
  code="$(readyz_code)"
  now="$(date +%s)"
  if [[ "$code" != "200" ]]; then
    if [[ -z "$readyz_failed_at" ]]; then
      readyz_failed_at="$now" readyz_failed_code="$code"
      log "/readyz failing (${code})"
    elif [[ "$readyz_up" == 1 ]]; then
      readyz_flaps=$(( readyz_flaps + 1 ))
      log "/readyz failing again (${code})"
    fi
    readyz_up=0 readyz_ok_at=""
  else
    if [[ "$readyz_up" == 0 ]]; then
      readyz_ok_at="$now"
      log "/readyz back to 200"
    fi
    readyz_up=1
  fi

  firing="$(firing_alerts)"
  now="$(date +%s)"
  while IFS= read -r alert; do
    [[ -z "$alert" ]] && continue
    grep -qxF "$alert" <<<"$pre_firing" && continue
    grep -q "^$alert " <<<"$alerts_seen" && continue
    alerts_seen+="$alert $now"$'\n'
    log "alert firing: $alert"
    if [[ "$alert" == "$STALL_ALERT" ]]; then
      stall_at="$now"
    elif [[ "$alert" == *BurnRate* && -z "$slo_alert_at" ]]; then
      slo_alert_at="$now" slo_alert_name="$alert"
    fi
  done <<<"$firing"

  lag="$(prom 'sum(fleet_consumer_lag)')"
  now="$(date +%s)"
  lag="${lag%.*}"
  [[ -n "$lag" ]] && (( lag > peak_lag )) && peak_lag="$lag"

  if [[ -n "$restored_at" ]]; then
    if [[ -n "$lag" ]] && (( lag <= baseline )); then
      [[ -z "$under_since" ]] && under_since="$now"
      if (( now - under_since >= RECOVERY_HOLD )); then
        recovered_at="$under_since"
        log "recovered: lag at or under ${baseline} since $(iso "$under_since")"
        break
      fi
    else
      under_since=""
    fi
    if (( now - restored_at >= TIMEOUT )); then
      log "gave up: not recovered ${TIMEOUT}s after restore"
      break
    fi
  fi

  sleep 1
done

# --- write the result -----------------------------------------------------------
mkdir -p "$ROOT/docs/drills"
out="$ROOT/docs/drills/${NAME}-$(date -u +%F).json"
[[ -e "$out" ]] && out="$ROOT/docs/drills/${NAME}-$(date -u +%F-%H%M%S).json"

# ts EPOCH|"" -> JSON string or null; secs FROM TO -> seconds or null.
ts() { if [[ -n "$1" ]]; then printf '"%s"' "$(iso "$1")"; else printf null; fi; }
secs() { if [[ -n "$1" && -n "$2" ]]; then printf '%d' $(( $2 - $1 )); else printf null; fi; }

first_detect=""
for t in "$readyz_failed_at" "$stall_at" "$slo_alert_at"; do
  [[ -n "$t" ]] && { [[ -z "$first_detect" ]] || (( t < first_detect )); } && first_detect="$t"
done

alerts_json="$(printf '%s' "$alerts_seen" | jq -R -s '
  split("\n") | map(select(length > 0) | split(" ") | {alert: .[0], epoch: (.[1] | tonumber)})')"

jq -n \
  --arg name "$NAME" --arg inject "$INJECT" --arg restore "$RESTORE" \
  --argjson hold "$HOLD" --argjson flaps "$readyz_flaps" --argjson stack_age "${stack_age:-null}" \
  --argjson baseline "$baseline" --argjson peak "$peak_lag" \
  --argjson injected "$(ts "$injected_at")" --argjson restored "$(ts "$restored_at")" \
  --argjson readyz_failed "$(ts "$readyz_failed_at")" --arg readyz_code "$readyz_failed_code" \
  --argjson readyz_ok "$(ts "$readyz_ok_at")" \
  --argjson stall "$(ts "$stall_at")" \
  --argjson slo "$(ts "$slo_alert_at")" --arg slo_name "$slo_alert_name" \
  --argjson recovered "$(ts "$recovered_at")" \
  --argjson ttd "$(secs "$injected_at" "$first_detect")" \
  --argjson ttd_readyz "$(secs "$injected_at" "$readyz_failed_at")" \
  --argjson ttd_stall "$(secs "$injected_at" "$stall_at")" \
  --argjson ttd_slo "$(secs "$injected_at" "$slo_alert_at")" \
  --argjson ttr "$(secs "$restored_at" "$recovered_at")" \
  --argjson alerts "$alerts_json" \
  '{
    drill: $name,
    inject: $inject,
    restore: $restore,
    hold_seconds: $hold,
    stack_age_seconds: $stack_age,
    baseline_lag: $baseline,
    peak_lag: $peak,
    timestamps: {
      injected: $injected,
      restored: $restored,
      readyz_failed: $readyz_failed,
      readyz_ok: $readyz_ok,
      stall_alert_firing: $stall,
      slo_alert_firing: $slo,
      recovered: $recovered
    },
    readyz_failed_code: (if $readyz_code == "" then null else $readyz_code end),
    readyz_refailures: $flaps,
    slo_alert: (if $slo_name == "" then null else $slo_name end),
    seconds: {
      time_to_detect: $ttd,
      to_readyz_failed: $ttd_readyz,
      to_stall_alert: $ttd_stall,
      to_slo_alert: $ttd_slo,
      time_to_recover: $ttr
    },
    alerts_fired: ($alerts | map({alert, firing: (.epoch | todate)}))
  }' >"$out"

log "wrote ${out#"$ROOT"/}"
cat "$out"

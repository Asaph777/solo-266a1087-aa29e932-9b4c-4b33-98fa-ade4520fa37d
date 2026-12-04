#!/usr/bin/env bash
# Executable log-cursor walkthrough for the CI loopback port allocator.
#
# Demonstrates the three behaviours added by the byte-cursor log store:
#
#   A. Post-exit continued reading: a paced, log-only failing worker streams
#      chunks; CI follows (job_id, instance_id, cursor) pages while the stream
#      is live, then after process exit pages the remaining pipe bytes with a
#      small page limit and reassembles every marker.
#   B. Cross-instance shared-cap eviction: three instances each write a large
#      deterministic stream under the SAME global byte budget; the earliest
#      collected bytes are evicted first. Cursor=0 reads report the lost
#      range; a lagging cursor inside the gap resumes from the retained
#      suffix with an identical next_cursor. The scenario-A job (already
#      released) is still queryable by its original instance id.
#   C. No-newline continuous writing: a worker writes a 4 KiB separator-free
#      burst before becoming READY; the chunk drain keeps the pipe empty so
#      readiness and release are not blocked.
#
# Run inside the Compose container (curl + jq are installed in the image and
# scripts/ is copied to /srv/scripts):
#   docker compose up -d --build
#   docker compose exec allocator /srv/scripts/log-cursor-demo.sh
#
# Or against a host-local / published control plane:
#   BASE_URL=http://127.0.0.1:8000 ./scripts/log-cursor-demo.sh
#
# The script is self-cleaning: every job it creates is released on exit.
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"

step() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
info() { printf '   %s\n' "$*"; }
fail() { printf '\033[1;31mASSERT FAILED: %s\033[0m\n' "$*" >&2; exit 1; }

api() { curl -fsS "$@"; }
jqget() { jq -r "$1"; }

# Release everything this (or any earlier interrupted) run left leased.
cleanup() {
  echo
  echo "== cleanup: releasing any non-RELEASED jobs =="
  curl -fsS "$BASE_URL/jobs" 2>/dev/null \
    | jq -r '.jobs[] | select(.state != "RELEASED") | .job_id' 2>/dev/null \
    | while IFS= read -r jid; do
        echo "   releasing $jid"
        curl -sS -X POST "$BASE_URL/jobs/$jid/release" >/dev/null 2>&1 || true
      done
}
trap cleanup EXIT

# ------------------------------------------------------------------ preflight
step "0) service + shared log budget"
api "$BASE_URL/healthz" | jq .
CFG="$(api "$BASE_URL/logs/config")"
echo "$CFG" | jq .
CAP="$(echo "$CFG" | jqget .total_max_bytes)"
READ_MAX="$(echo "$CFG" | jqget .read_max_bytes)"
info "shared LOG_TOTAL_MAX_BYTES=$CAP (read max per page=$READ_MAX)"
[ "$CAP" -ge 1 ] || fail "invalid cap in /logs/config"

# ============================================ A. post-exit continued reading
step "A) 进程退出后的续读：实时跟游标，退出后小页长拼回全部内容"

A_JOB="$(api -X POST "$BASE_URL/jobs/allocate")"
A_JID="$(echo "$A_JOB" | jqget .job_id)"
A_PORT="$(echo "$A_JOB" | jqget .port)"
info "job A=$A_JID port=$A_PORT"

A_START="$(api -X POST "$BASE_URL/jobs/$A_JID/start" \
  -H 'Content-Type: application/json' \
  -d '{"fail_before_listen": true, "wait": false,
       "emit_bytes": 1600, "emit_chunk_bytes": 200, "emit_delay": 0.2}')"
A_IID="$(echo "$A_START" | jqget .instance_id)"
info "instance A=$A_IID: 8 x 200B paced chunks (0.2s apart), then exit code 2"

# CI polling loop: always request from the previous next_cursor.
cursor=0
round=0
saw_live=0
FINAL_A=""
while [ "$round" -lt 40 ]; do
  round=$((round + 1))
  PAGE="$(api "$BASE_URL/jobs/$A_JID/instances/$A_IID/logs?cursor=$cursor")"
  ended="$(echo "$PAGE" | jqget .ended)"
  nextc="$(echo "$PAGE" | jqget .next_cursor)"
  nbytes="$(echo "$PAGE" | jqget .content_bytes)"
  lost="$(echo "$PAGE" | jq -c '.lost // null')"
  printf '   poll#%02d cursor=%-5s -> next_cursor=%-5s content_bytes=%-5s ended=%-5s lost=%s\n' \
    "$round" "$cursor" "$nextc" "$nbytes" "$ended" "$lost"
  if [ "$ended" = "false" ]; then saw_live=1; fi
  if [ "$ended" = "true" ] && [ "$nextc" = "$(echo "$PAGE" | jqget .retained_to)" ]; then
    FINAL_A="$PAGE"
    break
  fi
  cursor="$nextc"
  sleep 0.25
done
[ -n "$FINAL_A" ] || fail "A: never reached ended/final cursor"
[ "$saw_live" = "1" ] || fail "A: expected to observe an in-progress (ended=false) page"
[ "$(echo "$FINAL_A" | jqget .exit_code)" = "2" ] || fail "A: expected worker exit_code=2"
info "A: final page ended=true exit_code=2 next_cursor=$(echo "$FINAL_A" | jqget .next_cursor)"

# After exit, re-read from cursor 0 with a small limit and chain cursors;
# every one of the 8 EMIT_CHUNK records must come back in order.
info "A2: post-exit paged re-read with limit=250 (cursor chaining)"
cur=0
page_no=0
marker_total=0
raw_total=0
while :; do
  P="$(api "$BASE_URL/jobs/$A_JID/instances/$A_IID/logs?cursor=$cur&limit=250")"
  txt="$(echo "$P" | jq -r .content)"
  nxt="$(echo "$P" | jqget .next_cursor)"
  nb="$(echo "$P" | jqget .content_bytes)"
  ended="$(echo "$P" | jqget .ended)"
  lostc="$(echo "$P" | jqget '.lost.bytes // 0')"
  # The final partial page may contain no marker token; grep then exits 1.
  mc="$(printf '%s' "$txt" | { grep -o 'EMIT_CHUNK' || true; } | wc -l | tr -d ' ')"
  marker_total=$((marker_total + mc))
  raw_total=$((raw_total + nb))
  printf '   page#%02d cursor=%-6s next=%-6s raw=%-4s markers=%s lost_bytes=%s ended=%s\n' \
    "$page_no" "$cur" "$nxt" "$nb" "$mc" "$lostc" "$ended"
  page_no=$((page_no + 1))
  [ "$nxt" = "$cur" ] && fail "A2: cursor did not advance"
  cur="$nxt"
  if [ "$ended" = "true" ] && [ "$cur" = "$(echo "$P" | jqget .retained_to)" ]; then
    break
  fi
  [ "$page_no" -lt 100 ] || fail "A2: paging runaway"
done
info "A2: reassembled raw bytes=$raw_total, EMIT_CHUNK markers=$marker_total (expect >= 8)"
[ "$marker_total" -ge 8 ] || fail "A2: missing emitted markers after post-exit drain"

# The job query tail field only carries the current instance's retained lines.
A_VIEW="$(api "$BASE_URL/jobs/$A_JID")"
echo "$A_VIEW" | jq '{job_id, state, instance_id, log, worker_stderr_tail}'
echo "$A_VIEW" | jq -e --arg iid "$A_IID" \
  '.worker_stderr_tail | any(test($iid))' >/dev/null \
  || fail "A: job tail does not mention current instance $A_IID"

# Return A's port before the eviction scenario needs the whole band. The
# instance log record survives in the store regardless of RELEASED.
api -X POST "$BASE_URL/jobs/$A_JID/release" | jq '{job_id, state}'

# ============================================ B. cross-instance eviction
step "B) 跨实例共享上限淘汰：3 个实例各写 PER=$((CAP * 2 / 3)) 字节"

PER=$((CAP * 2 / 3))
info "cap=$CAP -> per-instance payload PER=$PER (three instances total $((PER * 3)) > cap)"

B_JIDS=()
B_IIDS=()
B_TAGS=(first middle newest)
for tag in "${B_TAGS[@]}"; do
  J="$(api -X POST "$BASE_URL/jobs/allocate")"
  jid="$(echo "$J" | jqget .job_id)"
  port="$(echo "$J" | jqget .port)"
  S="$(api -X POST "$BASE_URL/jobs/$jid/start" \
    -H 'Content-Type: application/json' \
    -d "{\"fail_before_listen\": true, \"wait\": false,
         \"emit_bytes\": $PER, \"emit_chunk_bytes\": 512}")"
  iid="$(echo "$S" | jqget .instance_id)"
  info "instance $tag: job=$jid port=$port iid=$iid"
  B_JIDS+=("$jid")
  B_IIDS+=("$iid")
done

# Wait for all three collectors to reach EOF/ended.
for idx in 0 1 2; do
  jid="${B_JIDS[$idx]}"; iid="${B_IIDS[$idx]}"
  for _ in $(seq 1 40); do
    P="$(api "$BASE_URL/jobs/$jid/instances/$iid/logs?cursor=0")"
    [ "$(echo "$P" | jqget .ended)" = "true" ] && break
    sleep 0.25
  done
done

printf '\n   %-8s %-14s %8s %8s %8s %10s %s\n' \
  tag instance end retained_from lost_bytes content_bytes marker_count
declare -A B_PAGE=()
for idx in 0 1 2; do
  tag="${B_TAGS[$idx]}"; jid="${B_JIDS[$idx]}"; iid="${B_IIDS[$idx]}"
  P="$(api "$BASE_URL/jobs/$jid/instances/$iid/logs?cursor=0")"
  endc="$(echo "$P" | jqget .retained_to)"
  base="$(echo "$P" | jqget .retained_from)"
  lostb="$(echo "$P" | jqget '.lost.bytes // 0')"
  cb="$(echo "$P" | jqget .content_bytes)"
  mc="$(echo "$P" | jq -r .content | { grep -o 'EMIT_CHUNK' || true; } | wc -l | tr -d ' ')"
  printf '   %-8s %-14s %8s %8s %8s %10s markers=%s\n' \
    "$tag" "$iid" "$endc" "$base" "$lostb" "$cb" "$mc"
  B_PAGE[$idx]="$P"
done

STATS="$(api "$BASE_URL/logs/config")"
TOTAL_NOW="$(echo "$STATS" | jqget .total_retained_bytes)"
info "store stats: $(echo "$STATS" | jq -c '{total_max_bytes,total_retained_bytes,instance_count}')"
[ "$TOTAL_NOW" -le "$CAP" ] || fail "B: retained total $TOTAL_NOW exceeds cap $CAP"
[ "$TOTAL_NOW" = "$CAP" ] || info "note: retained total=$TOTAL_NOW (cap=$CAP; extra trailing lines may settle below/at cap)"

P_FIRST="${B_PAGE[0]}"
P_MID="${B_PAGE[1]}"
P_NEW="${B_PAGE[2]}"
LOST_FIRST="$(echo "$P_FIRST" | jqget '.lost.bytes // 0')"
LOST_MID="$(echo "$P_MID" | jqget '.lost.bytes // 0')"
LOST_NEW="$(echo "$P_NEW" | jqget '.lost // "null"')"
info "lost bytes -> first=$LOST_FIRST middle=$LOST_MID newest=$LOST_NEW"
[ "$LOST_FIRST" -gt 0 ] || fail "B: earliest instance should have been evicted first"
[ "$LOST_MID" -gt 0 ] || fail "B: middle instance should show a partial prefix loss"
[ "$LOST_NEW" = "null" ] || fail "B: newest instance should be fully retained"

# Lagging CI: ask the middle instance with a stale cursor INSIDE its lost gap.
# The response must skip to the retained boundary and return the same suffix
# and next_cursor as the cursor=0 read — resume from still-retained bytes.
MID_IID="${B_IIDS[1]}"
STALE="$(api "$BASE_URL/jobs/${B_JIDS[1]}/instances/$MID_IID/logs?cursor=100")"
echo "$STALE" | jq '{cursor, next_cursor, retained_from, retained_to, lost, content_bytes}'
[ "$(echo "$STALE" | jqget '.lost.start')" = "100" ] || fail "B: stale read lost.start should equal requested cursor"
[ "$(echo "$STALE" | jqget .content)" = "$(echo "$P_MID" | jqget .content)" ] \
  || fail "B: stale cursor did not resume at the same retained suffix"
[ "$(echo "$STALE" | jqget .next_cursor)" = "$(echo "$P_MID" | jqget .next_cursor)" ] \
  || fail "B: stale read next_cursor mismatch"
info "B: lagging cursor=100 resumed at retained offset $(echo "$STALE" | jqget .retained_from); suffix identical"

# The released scenario-A job is still queryable by its ORIGINAL instance id;
# under the new pressure its oldest bytes may now be gone, but metadata and
# the lost range are served consistently.
A_OLD="$(api "$BASE_URL/jobs/$A_JID/instances/$A_IID/logs?cursor=0")"
echo "$A_OLD" | jq '{job_id, instance_id, ended, retained_from, retained_to, lost, next_cursor}'
[ "$(echo "$A_OLD" | jqget .instance_id)" = "$A_IID" ] || fail "B: original instance id of released job not queryable"
[ "$(echo "$A_OLD" | jqget .ended)" = "true" ] || fail "B: old instance should still be marked ended"
info "B: released job A original instance remains addressable while service runs"

# Return the three eviction-fixture jobs.
for idx in 0 1 2; do
  api -X POST "$BASE_URL/jobs/${B_JIDS[$idx]}/release" | jq '{job_id, state}'
done

# ============================================ C. no-newline continuous drain
step "C) 不换行持续写入 4KiB：READY 与归还不被日志拖慢"

C_JOB="$(api -X POST "$BASE_URL/jobs/allocate")"
C_JID="$(echo "$C_JOB" | jqget .job_id)"
info "job C=$C_JID"
T0="$(date +%s.%N)"
C_START="$(api -X POST "$BASE_URL/jobs/$C_JID/start" \
  -H 'Content-Type: application/json' \
  -d '{"wait": true, "wait_timeout": 20,
       "emit_bytes": 4096, "emit_chunk_bytes": 1024, "emit_no_newline": true}')"
T1="$(date +%s.%N)"
C_STATE="$(echo "$C_START" | jqget .state)"
C_IID="$(echo "$C_START" | jqget .instance_id)"
READY_DT="$(awk "BEGIN{printf \"%.2f\", $T1-$T0}")"
info "C: start returned state=$C_STATE instance=$C_IID in ${READY_DT}s (burst is written before bind)"
[ "$C_STATE" = "READY" ] || fail "C: no-newline burst worker did not reach READY: $C_START"

C_LOG="$(api "$BASE_URL/jobs/$C_JID/instances/$C_IID/logs?cursor=0")"
C_NEXT="$(echo "$C_LOG" | jqget .next_cursor)"
C_MARK="$(echo "$C_LOG" | jq -r .content | { grep -o 'EMIT_CHUNK' || true; } | wc -l | tr -d ' ')"
echo "$C_LOG" | jq '{cursor, next_cursor, retained_from, retained_to, lost, ended, content_bytes}'
info "C: cursor end=$C_NEXT (>=4096 emitted), EMIT_CHUNK markers=$C_MARK"
[ "$C_NEXT" -ge 4096 ] || fail "C: not all no-newline bytes reached the store"
[ "$C_MARK" -ge 4 ] || fail "C: expected 4 marker blocks in the no-newline stream"

T2="$(date +%s.%N)"
C_REL="$(api -X POST "$BASE_URL/jobs/$C_JID/release")"
T3="$(date +%s.%N)"
REL_DT="$(awk "BEGIN{printf \"%.2f\", $T3-$T2}")"
C_REL_STATE="$(echo "$C_REL" | jqget .state)"
info "C: release returned state=$C_REL_STATE in ${REL_DT}s"
[ "$C_REL_STATE" = "RELEASED" ] || fail "C: release did not reach RELEASED"
awk "BEGIN{exit !($REL_DT < 10)}" || fail "C: release took ${REL_DT}s — log draining may be blocking port return"

# ------------------------------------------------------------------ summary
step "DONE"
api "$BASE_URL/logs/config" | jq .
api "$BASE_URL/jobs" | jq '{jobs: [.jobs[] | {job_id, state, instance_id}]}'
echo
echo "log-cursor demo passed:"
echo "  - cursor pages + next_cursor + atomic lost ranges (scenario A/B)"
echo "  - post-exit pipe drain before ended (scenario A)"
echo "  - shared cap cross-instance FIFO eviction + lagging resume (scenario B)"
echo "  - original instance queryable after retry/release (scenario A/B)"
echo "  - no-newline drain never blocks READY/release (scenario C)"

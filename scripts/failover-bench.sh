#!/usr/bin/env bash
# Failover-under-load benchmark: runs the load harness against the compose
# cluster and kills a broker (docker kill = SIGKILL, a real crash) mid-run.
# The harness itself proves zero acknowledged-data loss and measures the
# unavailability window; this script only orchestrates the kill and restart,
# keyed off the harness announcing its measurement window (so image builds or
# slow warmups cannot skew the kill timing).
set -euo pipefail
cd "$(dirname "$0")/.."

RATE="${RATE:-100000}"
DURATION="${DURATION:-90}"
WARMUP="${WARMUP:-15}"
KILL_AFTER="${KILL_AFTER:-30}"   # Seconds into the measured window.
VICTIM="${VICTIM:-streaming-broker2}"
OUT="${OUT:-/out/BENCHMARKS.md}"
LOG="$(mktemp -t failover-bench)"

echo ">> Starting failover benchmark: rate=${RATE}/s duration=${DURATION}s, killing ${VICTIM} ${KILL_AFTER}s into the measured window"
echo ">> Harness output: ${LOG}"

docker compose run --build --rm bench failover \
  --bootstrap broker1:9092,broker2:9092,broker3:9092 \
  --topic bench-failover --partitions 6 --rf 3 \
  --producers 4 --consumers 3 --record-bytes 256 \
  --rate "$RATE" --warmup "$WARMUP" --duration "$DURATION" \
  --out "$OUT" > "$LOG" 2>&1 &
BENCH_PID=$!

# Wait for the harness to enter its measured window before starting the clock.
for _ in $(seq 1 300); do
  grep -q "measurement window started" "$LOG" && break
  kill -0 "$BENCH_PID" 2>/dev/null || break
  sleep 1
done
if ! grep -q "measurement window started" "$LOG"; then
  echo ">> Harness never reached its measurement window:"; cat "$LOG"; exit 1
fi

sleep "$KILL_AFTER"
echo ">> docker kill ${VICTIM} (simulated broker crash)"
docker kill "$VICTIM" >/dev/null

# Restart the victim later so the run also exercises rejoin + catch-up.
sleep 20
echo ">> Restarting ${VICTIM} (rejoins as follower and catches up)"
docker start "$VICTIM" >/dev/null

set +e
wait "$BENCH_PID"
STATUS=$?
set -e
cat "$LOG"
echo ">> Failover benchmark finished (exit ${STATUS})"
exit "$STATUS"

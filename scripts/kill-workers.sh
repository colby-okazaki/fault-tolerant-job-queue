#!/usr/bin/env bash
# Chaos test: SIGKILL a random running worker, start it again, repeat until
# stopped with Ctrl-C. Run it while scripts/bench.ts is running.
#
#   ./scripts/kill-workers.sh [seconds between kills, default 0.5]
set -euo pipefail
cd "$(dirname "$0")/.."

interval="${1:-0.5}"
kills=0
stopping=0
trap 'stopping=1' INT TERM # finish the current kill/start pair, then exit

while ((!stopping)); do
  ids=($(docker compose ps -q --status running worker))
  if ((${#ids[@]})); then
    id="${ids[RANDOM % ${#ids[@]}]}"
    # A worker may exit between listing and killing it; count only real kills.
    if docker kill --signal KILL "$id" >/dev/null 2>&1; then kills=$((kills + 1)); fi
    docker start "$id" >/dev/null 2>&1 || true
  fi
  sleep "$interval" || true
done
echo "killed $kills workers"

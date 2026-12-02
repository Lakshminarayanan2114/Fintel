#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .fintel-v5/supervisor.pid ]; then
  pid=$(cat .fintel-v5/supervisor.pid)
  if [[ "$pid" =~ ^[0-9]+$ ]] && [ -r "/proc/$pid/cmdline" ] && tr '\0' ' ' < "/proc/$pid/cmdline" | grep -q 'fintel_v5.supervisor'; then
    kill -TERM "$pid"
    for i in $(seq 1 240); do
      [ -f .fintel-v5/supervisor.pid ] || break
      sleep 1
    done
    if [ -f .fintel-v5/supervisor.pid ]; then echo 'Supervisor still stopping; inspect logs. Infrastructure left running.'; exit 1; fi
  else
    echo 'Stale PID file; no signal sent. Inspect service processes before stopping infrastructure.'
    exit 1
  fi
fi
if [ "${1:-}" = "--infra" ]; then docker compose --env-file .env.v5 -f compose.v5.yml stop; fi
echo 'Stopped managed services; checkpoints, outbox, Delta tables and Docker volumes preserved.'

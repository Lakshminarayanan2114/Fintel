#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[ -x .venv-v5/bin/python ] && [ -f .env.v5 ] || { echo 'Run bash scripts/setup-v5.sh first'; exit 1; }
mkdir -p .fintel-v5/logs
if [ -f .fintel-v5/supervisor.pid ]; then
  pid=$(cat .fintel-v5/supervisor.pid)
  if [[ "$pid" =~ ^[0-9]+$ ]] && [ -r "/proc/$pid/cmdline" ] && tr '\0' ' ' < "/proc/$pid/cmdline" | grep -q 'fintel_v5.supervisor'; then
    echo 'FinTel V5 supervisor already running'; exit 0
  fi
fi
docker compose --env-file .env.v5 -f compose.v5.yml up -d
.venv-v5/bin/python -m fintel_v5.infra
nohup .venv-v5/bin/python -m fintel_v5.supervisor > .fintel-v5/logs/supervisor.log 2>&1 < /dev/null &
pid=$!
sleep 3
kill -0 "$pid" 2>/dev/null || { tail -30 .fintel-v5/logs/supervisor.log; exit 1; }
echo 'Supervisor started. Spark and models may need time to initialize.'
echo 'Use bash scripts/status-v5.sh; open private port 8501 after dashboard is ready.'

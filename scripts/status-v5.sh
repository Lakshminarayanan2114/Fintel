#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --env-file .env.v5 -f compose.v5.yml ps
.venv-v5/bin/python - <<'PY'
from fintel_v5.settings import DATA, now, parse_time
import json, os, subprocess
for f in sorted(DATA.glob('*.health.json')):
    try:
        h=json.loads(f.read_text())
        pid=h.get('child_pid',h['pid'])
        try: os.kill(pid,0)
        except OSError: h['status']='not running'
        print(h['service'],h['status'],'heartbeat_age_seconds=',int((now()-parse_time(h['updated_at'])).total_seconds()),'kafka_lag=',h.get('kafka_lag','unknown'))
    except Exception as exc: print(f.name,type(exc).__name__)
PY
if curl -fsS --max-time 3 http://localhost:8501/_stcore/health >/dev/null; then echo 'Dashboard HTTP: healthy'; else echo 'Dashboard HTTP: not ready'; fi
echo 'Logs: .fintel-v5/logs/*.log'

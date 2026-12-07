#!/usr/bin/env bash
# Fresh Linux / Codespaces installation. Does not depend on the old machine.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
command -v java >/dev/null || { echo "Java 17 required; use repository devcontainer."; exit 2; }
command -v docker >/dev/null || { echo "Docker required; use repository devcontainer."; exit 2; }
docker info >/dev/null
docker compose version >/dev/null
python3 -c 'import sys; assert sys.version_info[:2]==(3,11), "Python 3.11 required"'
echo "CPU cores: $(nproc)"
df -h .
if [[ ! -x .venv-v6/bin/python ]]; then python3 -m venv .venv-v6; fi
source .venv-v6/bin/activate
if [[ ! -f .venv-v6/.portable-installed ]]; then
    python -m pip install --no-cache-dir --upgrade pip
    python -m pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu
    python -m pip install --no-cache-dir -r fintel_v6/requirements.txt
    touch .venv-v6/.portable-installed
fi
python - <<'PY'
from pathlib import Path
import secrets
p=Path('.env.v6')
if not p.exists():
    s=Path('.env.v6.example').read_text()
    s=s.replace('CHANGE_ME',secrets.token_hex(20))
    s=s.replace('SPARK_SHUFFLE_PARTITIONS=6','SPARK_SHUFFLE_PARTITIONS=4')
    s=s.replace('ACTIVE_LIMIT=55','ACTIVE_LIMIT=51')
    p.write_text(s)
if 'CHANGE_ME' in p.read_text():
    raise SystemExit('Existing .env.v6 still has placeholder credentials. Configure it without replacing existing database credentials.')
p.chmod(0o600)
PY
export HF_HUB_OFFLINE=0 MODEL_DEVICE=cpu NLP_CPU_THREADS=1
# Load and validate actual model; caches are reused on restart.
python - <<'PY'
from fintel_v6.silver.models import finbert
p=finbert(['Financial markets report changes in quarterly earnings.'])[0]
assert p['sentiment'] in ('positive','negative','neutral')
print('FinBERT inference ready')
PY
python -m compileall -q fintel_v6 tests/test_refined_profile.py
python -m pytest -q tests/test_refined_profile.py
echo "Setup complete. Start: bash scripts/run-v6-portable.sh sim"

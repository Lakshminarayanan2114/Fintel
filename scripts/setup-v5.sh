#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
if [ ! -f .env.v5 ]; then
  python3 - <<'PY'
from pathlib import Path
import secrets
Path('.env.v5').write_text(Path('.env.v5.example').read_text().replace('GENERATE_ON_SETUP',secrets.token_hex(24)))
PY
fi
python3 -m venv .venv-v5
.venv-v5/bin/python -m pip install --upgrade pip
# CPU wheels by default for Codespaces; set MODEL_DEVICE=cpu or auto at runtime.
.venv-v5/bin/python -m pip install 'torch>=2.4,<3' --index-url https://download.pytorch.org/whl/cpu
.venv-v5/bin/python -m pip install -r fintel_v5/requirements.txt
echo 'Setup installed. Run bash scripts/start-v5.sh to launch.'

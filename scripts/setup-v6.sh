#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
command -v java >/dev/null || { echo "Install Java 17 first"; exit 1; }
python3 -m venv .venv-v6
source .venv-v6/bin/activate
python -m pip install --upgrade pip
python -m pip install torch --index-url https://download.pytorch.org/whl/cpu
python -m pip install -r fintel_v6/requirements.txt
[[ -f .env.v6 ]] || cp .env.v6.example .env.v6
python -m compileall -q fintel_v6
python -m pytest -q tests_v6
echo "Configure .env.v6 before starting."

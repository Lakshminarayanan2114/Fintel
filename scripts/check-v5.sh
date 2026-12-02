#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
.venv-v5/bin/python -m compileall -q fintel_v5 tests_v5
.venv-v5/bin/python -m pytest -q tests_v5
for f in scripts/*-v5.sh; do bash -n "$f"; done
docker compose --env-file .env.v5 -f compose.v5.yml config --quiet

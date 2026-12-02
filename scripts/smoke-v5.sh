#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --env-file .env.v5 -f compose.v5.yml up -d
.venv-v5/bin/python -m fintel_v5.infra
.venv-v5/bin/python -m fintel_v5.smoke

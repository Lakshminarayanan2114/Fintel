#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv-v6/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
export OMP_NUM_THREADS=${NLP_CPU_THREADS:-1} MKL_NUM_THREADS=${NLP_CPU_THREADS:-1} TOKENIZERS_PARALLELISM=false
export TZ=UTC
if [[ "${V6_EXTERNAL_INFRA:-false}" != "true" ]]; then
  if [[ "${EXTERNAL_POSTGRES:-false}" == "true" ]]; then
    docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 up -d kafka
  else
    docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 up -d
  fi
fi
exec python -m fintel_v6.supervisor

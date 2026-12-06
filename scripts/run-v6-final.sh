#!/usr/bin/env bash
# Candidate performance profile; all sources, rows and checkpoint identities preserved.
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv-v6/bin/activate
python -c 'import psycopg_pool' || { echo "Install python -m pip install -r fintel_v6/requirements.txt first" >&2; exit 2; }
export V6_HYBRID=true
export V6_SCHEDULER_POOLS="${V6_SCHEDULER_POOLS:-true}"
export V6_DB_POOL="${V6_DB_POOL:-true}"
export V6_DB_POOL_SIZE="${V6_DB_POOL_SIZE:-6}"
export V6_FINBERT_CACHE_SIZE="${V6_FINBERT_CACHE_SIZE:-4096}"
# Lower small-metadata job parallelism and reserve more time for Silver.
# These are tunable candidates, not measured SLA results.
export DELTA_SNAPSHOT_PARTITIONS="${DELTA_SNAPSHOT_PARTITIONS:-1}"
export GOLD_TRIGGER_SECONDS="${GOLD_TRIGGER_SECONDS:-30}"
export STOCK_REJECT_TRIGGER_SECONDS="${STOCK_REJECT_TRIGGER_SECONDS:-120}"
export V6_RUN_MODE="${V6_RUN_MODE:-auto}"
exec bash scripts/run-v6-complete.sh

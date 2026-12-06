#!/usr/bin/env bash
# Office/demo profile. Reuse an existing committed-file environment or fresh data.
set -euo pipefail
cd "$(dirname "$0")/.."
export V6_RUN_MODE="${1:-${V6_RUN_MODE:-auto}}"
export V6_COMMITTED_FILE_SOURCE=true
export V6_RSS_DIRECT=true
export V6_FINBERT_BATCH_WARMUP=true
export V6_START_PRODUCERS_AFTER_ENGINE=true
export SEMANTIC_ENABLED=false
export V6_EXCLUSIVE_DELTA_WRITER=false
export ACTIVE_LIMIT="${ACTIVE_LIMIT:-51}"
export PYTHON_BRONZE_BATCH_SECONDS="${PYTHON_BRONZE_BATCH_SECONDS:-0.25}"
export PYTHON_BRONZE_NEWS_MAX_RECORDS="${PYTHON_BRONZE_NEWS_MAX_RECORDS:-12}"
export NEWS_MAX_FILES_OVERRIDE=1
export TRIGGER_SECONDS="${TRIGGER_SECONDS:-0.5}"
export GOLD_TRIGGER_SECONDS="${GOLD_TRIGGER_SECONDS:-30}"
export STOCK_REJECT_TRIGGER_SECONDS="${STOCK_REJECT_TRIGGER_SECONDS:-120}"
export RAYON_NUM_THREADS="${RAYON_NUM_THREADS:-1}"
export ARROW_IO_THREADS="${ARROW_IO_THREADS:-1}"
exec bash scripts/run-v6-final.sh

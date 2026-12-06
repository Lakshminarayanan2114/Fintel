#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cores=$(nproc)
master='local[4]'; heap='3g'
news_offsets=256; news_files=16; gold_trigger=15; reject_trigger=60
if [[ "$cores" -lt 4 ]]; then
  master="local[$cores]"; heap='1500m'
  news_offsets=64; news_files=4; gold_trigger=5; reject_trigger=30
  echo "Using a constrained Spark profile on $cores logical CPUs. All Nifty 50 subscriptions remain enabled."
fi
export V6_PREVIEW_ONLY=false V6_REPLAY_ONLY=false V6_PRODUCER_PREVIEW=true LIVE_TICK=false
export SPARK_MASTER="${SPARK_MASTER_OVERRIDE:-$master}"
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY_OVERRIDE:-$heap}"
export STOCK_MAX_OFFSETS="${STOCK_MAX_OFFSETS_OVERRIDE:-20000}"
export NLP_CPU_THREADS=1
export HF_HUB_OFFLINE="${HF_HUB_OFFLINE:-0}"
export NEWS_MAX_FILES="${NEWS_MAX_FILES_OVERRIDE:-$news_files}"
export NEWS_MAX_OFFSETS="${NEWS_MAX_OFFSETS_OVERRIDE:-$news_offsets}"
export GOLD_TRIGGER_SECONDS="${GOLD_TRIGGER_SECONDS:-$gold_trigger}"
export STOCK_REJECT_TRIGGER_SECONDS="${STOCK_REJECT_TRIGGER_SECONDS:-$reject_trigger}"
# Clock records already advance the watermarks during quiet periods.
export V6_NO_DATA_MICROBATCHES=false
# Do not override shuffle partitions: stateful checkpoints require the original setting.
exec bash scripts/start-v6.sh

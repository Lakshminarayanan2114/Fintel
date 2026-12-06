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
export V6_PREVIEW_ONLY=false V6_REPLAY_ONLY=false V6_PRODUCER_PREVIEW=true
# Keep simulation as the default for existing automation; select auto for the demo.
case "${V6_RUN_MODE:-sim}" in
  sim) export LIVE_TICK=false ;;
  auto|live)
    source .venv-v6/bin/activate
    market_open=$(python -c 'from fintel_v6.common.settings import session_open,now; print("true" if session_open(now()) else "false")')
    if [[ "${V6_RUN_MODE}" == live && "$market_open" != true ]]; then
      echo "NSE session is closed according to configured IST calendar; use sim or auto." >&2
      exit 2
    fi
    export LIVE_TICK="$market_open"
    ;;
  *) echo "V6_RUN_MODE must be sim, live or auto" >&2; exit 2 ;;
esac
echo "FinTel mode: LIVE_TICK=$LIVE_TICK (selected at launch)"
# Explicit overrides are available for rollback and comparable benchmarks.
export V6_HYBRID="${V6_HYBRID:-false}"
export V6_DELTA_RS_BRONZE="${V6_DELTA_RS_BRONZE:-true}"
export V6_DELTA_RS_STOCK="${V6_DELTA_RS_STOCK:-true}"
export V6_DELTA_RS_NEWS="${V6_DELTA_RS_NEWS:-true}"
export V6_ARROW_STOCK_BARS="${V6_ARROW_STOCK_BARS:-true}"
export V6_DIRECT_STOCK_QUOTES="${V6_DIRECT_STOCK_QUOTES:-true}"
export V6_SCHEDULER_POOLS="${V6_SCHEDULER_POOLS:-false}"
# Bound native worker pools to avoid oversubscribing a four-core Codespace.
export RAYON_NUM_THREADS="${RAYON_NUM_THREADS:-2}"
export ARROW_IO_THREADS="${ARROW_IO_THREADS:-2}"
export OPENBLAS_NUM_THREADS="${OPENBLAS_NUM_THREADS:-1}"
export NUMEXPR_NUM_THREADS="${NUMEXPR_NUM_THREADS:-1}"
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

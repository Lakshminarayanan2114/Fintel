#!/usr/bin/env bash
# Codespaces only. Retains the established simulation/live identities.
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv-v6/bin/activate
profile="${FINTEL_PROFILE_ENV:-$HOME/fintel-logs/incremental-load.env}"
[[ -f "$profile" ]] || { echo "Missing established environment: $profile" >&2; exit 2; }
source "$profile"
mode="${1:-sim}"
case "$mode" in
  sim)
    export LIVE_TICK=false
    export V6_STOCK_TOPIC=fintel-load-stock-a7105228bc V6_NEWS_TOPIC=fintel-load-news-a7105228bc
    export STREAMLIT_PORT=8502 ;;
  live)
    export LIVE_TICK=true
    export V6_STOCK_TOPIC=fintel-live-stock-a7105228bc V6_NEWS_TOPIC=fintel-live-news-a7105228bc
    export STREAMLIT_PORT=8503
    python -c 'from fintel_v6.common.settings import session_open,now; raise SystemExit(0 if session_open(now()) else "Market closed; use sim")' ;;
  *) echo "Use sim or live" >&2; exit 2 ;;
esac
if pgrep -f '^python -m fintel_v6.supervisor$' >/dev/null || pgrep -f '/python -m fintel_v6.supervisor$' >/dev/null; then
  echo "Existing supervisor detected. Stop it gracefully before launch." >&2; exit 2
fi
free_kb=$(df -Pk /workspaces | awk 'NR==2 {print $4}')
min_kb=$(( ${FINTEL_MIN_DISK_GIB:-3} * 1024 * 1024 ))
if (( free_kb < min_kb )); then
  echo "Disk headroom insufficient: ${free_kb} KiB available; required ${min_kb} KiB. No data was deleted." >&2
  exit 2
fi
unset FINTEL_RUN_ID
export V6_RUN_MODE="$mode" V6_EXTERNAL_INFRA=true V6_SKIP_DASHBOARD=false
export V6_ENGINE_READY_TIMEOUT=600 HF_HUB_OFFLINE=1
export V6_RSS_REVALIDATE_RAW=true V6_RECENT_SILVER_QUOTES=true
# Modest candidate batching changes; checkpoint layout and shuffle partitions unchanged.
export GOLD_TRIGGER_SECONDS="${REFINED_GOLD_TRIGGER_SECONDS:-60}"
export GOLD_STOCK_MAX_FILES="${REFINED_GOLD_STOCK_MAX_FILES:-128}"
export GOLD_NEWS_MAX_FILES="${REFINED_GOLD_NEWS_MAX_FILES:-128}"
export STOCK_REJECT_TRIGGER_SECONDS="${REFINED_STOCK_REJECT_TRIGGER_SECONDS:-300}"
export PYTHON_BRONZE_NEWS_MAX_RECORDS="${REFINED_BRONZE_NEWS_RECORDS:-32}"
export NEWS_MAX_FILES_OVERRIDE=1
export FINTEL_LOG_DIR="$HOME/fintel-logs"
mkdir -p "$FINTEL_LOG_DIR"
python -c 'from fintel_v6.common.settings import SCHEMA,DATA,STOCK_TOPIC,NEWS_TOPIC; print("SCHEMA:",SCHEMA,"DATA:",DATA,"TOPICS:",STOCK_TOPIC,NEWS_TOPIC)'
echo "Dashboard port: $STREAMLIT_PORT"
echo "Performance logs: $FINTEL_LOG_DIR/{LAYER_PERFORMANCE,SLOW_BATCHES,PERFORMANCE_SUMMARY}.log"
docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 up -d
exec bash scripts/run-v6-demo.sh "$mode"

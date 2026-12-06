#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cores=$(nproc)
master='local[4]'; heap='3g'
if [[ "$cores" -lt 4 ]]; then
  master="local[$cores]"; heap='2g'
  echo "Full Nifty 50 profile requires at least 4 logical cores for the recommended benchmark."
  echo "Set V6_ALLOW_SMALL_MACHINE=true only for a constrained diagnostic run."
  [[ "${V6_ALLOW_SMALL_MACHINE:-false}" == true ]] || exit 2
fi
export V6_PREVIEW_ONLY=false V6_REPLAY_ONLY=false V6_PRODUCER_PREVIEW=true
export SPARK_MASTER="${SPARK_MASTER_OVERRIDE:-$master}"
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY_OVERRIDE:-$heap}"
export STOCK_MAX_OFFSETS="${STOCK_MAX_OFFSETS_OVERRIDE:-20000}"
export NLP_CPU_THREADS=1 FINBERT_PANDAS_UDF=true
export NEWS_MAX_FILES=2
# Do not override shuffle partitions: stateful checkpoints require the original setting.
exec bash scripts/start-v6.sh

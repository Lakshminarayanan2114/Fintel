# FinTel V6 refined — Codespaces verification runbook

Branch: fintel-v6-refined. Baseline: 977954fd6a74ba643b7a686ee9aab3627670fd92.
This branch is a test candidate, not a certified SLA result. The original branch is unchanged.

## Pull and validate

Stop the existing supervisor gracefully before switching branches. Preserve any uncommitted local changes; do not reset or discard them.

    cd /workspaces/Fintel
    git status --short
    git fetch origin
    git switch --track origin/fintel-v6-refined
    source .venv-v6/bin/activate
    python -m compileall -q fintel_v6 tests/test_refined_profile.py
    python -m pytest -q tests/test_refined_profile.py

For an already-created local branch use git switch fintel-v6-refined and git pull --ff-only.

Inspect disk: df -h /workspaces. The launcher requires 3 GiB headroom by default and deletes nothing. If blocked, identify obsolete files or increase storage; never prune live volumes or checkpoints.

## Optional news recovery (stopped pipeline, PostgreSQL only)

    docker start fintelv6-postgres-1
    docker exec fintelv6-postgres-1 pg_isready
    source ~/fintel-logs/incremental-load.env
    export LIVE_TICK=false
    python -m fintel_v6.gold.reconcile_news --days 7

If recoverable canonical rows are reported, apply:

    python -m fintel_v6.gold.reconcile_news --days 7 --apply

This repairs SQL news projections using actual committed canonical Silver records. It does not change Gold windows or replay offsets, invent articles, or override conflicting publication evidence. A zero canonical count means further ingestion diagnosis is required.

## Start and monitor

    bash scripts/run-v6-refined.sh sim 2>&1 | tee ~/fintel-logs/REFINED_CURRENT.log

Open private forwarded port 8502. Live mode uses port 8503 and refuses startup outside configured market hours.

In a second terminal:

    cd /workspaces/Fintel
    source .venv-v6/bin/activate
    source ~/fintel-logs/incremental-load.env
    export LIVE_TICK=false
    python -m fintel_v6.audit.summary --follow

Third terminal, slow batches:

    tail -F ~/fintel-logs/SLOW_BATCHES.log

Files are rotating JSON lines under ~/fintel-logs:
- LAYER_PERFORMANCE.log: every drained audit batch, start and completion timestamps in IST, duration in seconds, counts and details.
- SLOW_BATCHES.log: stage-specific breaches and failures.
- PERFORMANCE_SUMMARY.log: rolling five-minute and cumulative current-run statistics every 30 seconds and final shutdown summary.

These files are generated downstream of durable audit storage. If file writing fails, PostgreSQL audit remains authoritative. A crash during drain may repeat a JSON line; attempt_id identifies the record. Spark completion is derived from the reported trigger start plus triggerExecution duration.

## Observe

Dashboard now contains finalized stock Gold windows and integrated Gold windows independently. Analytics uses distinct finalized/provisional traces, a rolling fixed-axis viewport and a news rail with genuine publication or Silver projection times. Dotted gaps are not observed prices. Toggle Follow latest off to inspect historical data. A spinner/status indicates waiting rather than inventing output. The newest stock projection is guarded against older overwrites, and the recent Silver quote worker does not change the main historical serving cursor.

Verify actual event age and new finalized Gold windows, not cumulative counts. Gold still uses five-minute windows, one-minute slides and ten-minute watermarks; no matching eligible news means no integrated rows. Keep the run long enough for watermark advancement (typically more than 15 minutes of advancing event time for initial windows), subject to disk headroom. News fixtures must be isolated from the demonstration.

The 60-second Gold trigger, 128-file cap and 32-record Bronze news cap are candidate settings, not measured speed guarantees. They can be overridden with REFINED_GOLD_TRIGGER_SECONDS, REFINED_GOLD_STOCK_MAX_FILES, REFINED_GOLD_NEWS_MAX_FILES, REFINED_BRONZE_NEWS_RECORDS. Benchmark full triggers, freshness and lag separately.

## Graceful stop

    pkill -TERM -f '^python -m fintel_v6.supervisor$'
    pgrep -af 'fintel_v6.supervisor|fintel_v6.engine|SparkSubmit|fintel_v6.common.producer|streamlit'

Stop the monitor with Ctrl+C. Stop Docker containers only after processing stops. Preserve checkpoints.

## Remaining verification

Run the tests and actual simulation/live pipeline on Codespaces. Compare with equivalent workload baseline. A passing UI health check, a successful batch status, or a historical Gold count does not prove demo readiness.

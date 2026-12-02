# FinTel V5 — Codespaces execution and agent handoff

**Status:** implementation committed on the fintel-v5 branch; runtime validation is pending in Codespaces. Main/V4 is unchanged. Do not claim production readiness until the checks and smoke test below pass.

## Quick start (VS Code remote Codespaces)

1. On GitHub select branch fintel-v5, Code > Codespaces > Create codespace on fintel-v5. Choose at least 4 vCPU / 16 GB; 8 vCPU / 32 GB is preferable for two Spark JVMs plus CPU NLP.
2. Open it with VS Code Desktop using the GitHub Codespaces extension. Sign into GitHub; use the Codespaces command to connect. All commands run in the remote terminal, not the Windows host.
3. If reusing a Codespace, ensure your working tree is clean, then run git fetch origin && git switch fintel-v5 && git pull --ff-only. Rebuild the dev container to apply .devcontainer/devcontainer.json (Docker-in-Docker, Python 3.11, Java 17).
4. The postCreateCommand installs the virtual environment and creates a random local PostgreSQL password in .env.v5. If setup failed or did not run, run it manually.

```bash
bash scripts/setup-v5.sh
bash scripts/check-v5.sh
bash scripts/start-v5.sh
bash scripts/status-v5.sh
```

Open port 8501 from the VS Code Ports panel; keep the port private. No external PostgreSQL credentials or API key are required by the default Yahoo/RSS collectors. Provider access can be throttled or unavailable. FinBERT and MiniLM weights download from Hugging Face on first inference; Maven dependencies download on Spark startup. To pre-download and verify model devices, run .venv-v5/bin/python -m fintel_v5.models. Standard Codespaces are CPU-only. For GPU deployment install the CUDA-compatible PyTorch wheel and configure MODEL_DEVICE=cuda.

Stop/resume without removing data:

```bash
bash scripts/stop-v5.sh --infra
bash scripts/start-v5.sh
```

Do not run docker compose down -v, delete .fintel-v5, delete checkpoints, or reset Kafka offsets to solve a routine failure. Codespace deletion can destroy local files/volumes; export data/back up externally for durable long-term storage.

## Architecture

```mermaid
flowchart LR
  Y[Yahoo completed minute bars] --> SP[Stock collector + SQLite outbox]
  R[Google News RSS] --> NP[News collector + SQLite outbox]
  SP --> KS[Stock Kafka topic]
  NP --> KN[News Kafka topic]
  KS --> BS[Stock Delta Bronze]
  KN --> BN[News Delta Bronze]
  BS --> SS[Stock Silver validation]
  BN --> SN[News Silver validation and MiniLM / FinBERT]
  SS --> GS[Transactional Gold stock + windows]
  SN --> GN[Transactional Gold news + semantic mappings]
  GS --> PG[(PostgreSQL fintel_v5)]
  GN --> PG
  PG --> UI[Streamlit: Dashboard / Analytics / Audit]
```

No indefinite stock/news as-of carry-forward. A single Plotly figure spans historical and current sessions. News is placed at actual publication time, with the last observed market bar within a bounded tolerance; unmatched news has a separate strip on the same datetime axis. Missing data stays missing. Observed market returns do not prove news caused the price movement. Live evaluation also considers when the article became available to FinTel.

## File map for coding agents

| File | Responsibility |
|---|---|
| .devcontainer/devcontainer.json | Codespace environment; private forwarded dashboard port |
| compose.v5.yml | Single-node KRaft Kafka and PostgreSQL 16 with persistent volumes |
| .env.v5.example | Central environment settings; copy to private .env.v5 via setup |
| scripts/setup-v5.sh | Python virtualenv and CPU model dependencies |
| scripts/start-v5.sh | Compose startup, migration/topic readiness, supervisor |
| scripts/status-v5.sh | Docker status, process heartbeats and dashboard health |
| scripts/stop-v5.sh | Signal supervisor; optional infrastructure stop; preserve state |
| scripts/check-v5.sh | Compile, unit tests, shell syntax and Compose config |
| scripts/smoke-v5.sh | Isolated end-to-end fixture test |
| fintel_v5/settings.py | IST parsing, market calendar, logging, paths and DSN |
| fintel_v5/companies.py | 13-company universe retained from V4 |
| fintel_v5/company_filter.py, financial_filter.py | Existing financial and company rules |
| fintel_v5/core.py, validation.py | Stable identity, validation, freshness, event alignment |
| fintel_v5/producer.py | Concurrent bounded fetch, lookback, SQLite outbox, Kafka acknowledgments |
| fintel_v5/streaming.py | Independent stock/news Spark jobs; native Delta Bronze and batch-committed Silver |
| fintel_v5/models.py | Batched MiniLM/FinBERT, explicit CPU/CUDA and synchronized timing |
| fintel_v5/db.py, schema.sql, migration_002.sql | PostgreSQL schema migrations and validation |
| fintel_v5/storage.py | Atomic Gold writes, idempotency, audit, event-time window repair and alerts |
| fintel_v5/health.py, supervisor.py, infra.py | Health and lag snapshots, process lifecycle, retries and infrastructure setup |
| fintel_v5/dashboard.py | Dashboard, historical/current timeline and audit |
| fintel_v5/smoke.py, tests_v5/test_core.py | Isolated integration and pure logic tests |
| Final_Pipeline/ | Original V4 and historical code; do not start together with V5 on same ports |

## Data and time contracts

All application event timestamps have explicit offsets; naive timestamps are rejected. Spark and PostgreSQL session timezone is Asia/Kolkata; PostgreSQL TIMESTAMPTZ stores absolute instants. Dashboard converts to Asia/Kolkata. Logs use IST. RSS article publication time is separate from fetch time and Gold database write time (visible after transaction commit). Kafka Bronze retains Kafka broker timestamp and partition/offset. Minute bar timestamps represent completed bar END times, not individual trade events. Do not convert a naive timestamp to IST by relabeling unknown data.

The default regular trading calendar is Mon–Fri 09:15–15:30 IST, excluding dates configured in NSE_HOLIDAYS. Populate official holiday dates before relying on market status. Special sessions are not automated. Provider may be delayed. A market observation is stale if older than STOCK_MAX_AGE_SECONDS. No fake 100 ms ticks; if the project specification needs a load generator, add it only to isolated fixture topics and never mix with market data.

Stock: Yahoo chart endpoint (same provider as V4), one-minute completed close bars, five-day initial lookback and daily catch-up plus current-day polling and a short post-close catch-up; HISTORY_DAYS selects 1 or 5-day provider ranges. No paid API, verified alternate-provider adapter or exchange-grade feed included. Backfill older than provider coverage requires a licensed historical data adapter. The chart can show only stored observations. Corrections have stable observation IDs with updated price and fetch timestamp; Kafka outbox is at-least-once, not exactly-once publishing.

News: all accepted unseen RSS articles in rolling lookback, not latest-only. Missing/failed company fetch retries next poll. RSS search is not exhaustive; publisher access and original content limitations apply. Existing relevance rules are conservative. News sentiment is article-level, not target-specific. Semantic duplicates are marked per company with bounded 24-hour candidates; all raw articles/mappings retained; canonical_news excludes duplicate mappings. No historical article is attached to a current stock window solely because it was fetched recently.

## Storage and recovery

V5 uses separate Kafka topics and PostgreSQL schema. Data is under .fintel-v5 (overridable with FINTEL_DATA_DIR). Each stock/news Spark process writes Kafka to Delta Bronze using native streaming checkpoint, then independently reads Bronze and commits a Silver batch using txnAppId and txnVersion. Silver payloads contain normalized/enriched records or quarantine reasons. Gold reads the committed Silver rows; stock/news writes and audit key commit in the same PostgreSQL transaction. Crash between Silver and Gold is safe to retry with original checkpoint ID. Never reuse a checkpoint identity after deleting its checkpoint directory.

Tables: stock_observations, stock_metrics, news_articles, article_symbols, news_duplicates, alerts, audit_batches, dead_letters, schema_migrations, service_health (reserved; health files currently power dashboard). Views: market_prices, news_sentiment, canonical_news, metrics_status. Stock windows: 5-minute span, 1-minute slide, computed from observed minute closes, not true intrabar OHLC. Window metrics update for late/backfill data; settled flag uses max event time minus 10 minutes and is not an immutable finality guarantee. No watermark-based drops. Live chart uses stock_observations, avoiding the finalized-window delay.

Audit counters refer to Kafka records processed by Silver/Gold; stock_new, stock_repeated, stock_corrected and invalid_records separate actual input outcomes. News counts unique articles and company mappings separately, plus repeats/semantic duplicate mappings. Late-record drop count is zero by design (no watermark discards); not a measurement of all out-of-order arrivals. Lag is reported only if Spark provides end/latest offsets. Independent market/news alerts are not trading recommendations.

## Agent execution checklist

Read this file and AGENTS.md first. Inspect branch and working tree. Do not start V4. Confirm Docker, Java, Python, disk capacity, .env.v5 and private dashboard port. Run setup/check, then run the isolated smoke test **before** starting the production-data collectors:

```bash
bash scripts/check-v5.sh
bash scripts/smoke-v5.sh
bash scripts/start-v5.sh
bash scripts/status-v5.sh
```

Smoke creates unique Kafka topics, a unique PostgreSQL database and a separate local checkpoint directory under .fintel-v5/smoke-*. It sends explicitly synthetic fixtures, checks stock deduplication, invalid record quarantine, FinBERT/MiniLM inference, two article mappings, and restart/replay. Model downloads may make the first run slow. Smoke resources remain for investigation; clean them up only after verifying exact names and with user approval. No synthetic data enters the normal V5 schema.

If any check fails, inspect exact error, patch minimally, rerun tests and record results. Do not claim tests passed without command output. Useful diagnostics:

```bash
git status --short
git log -5 --oneline
docker compose --env-file .env.v5 -f compose.v5.yml ps
docker compose --env-file .env.v5 -f compose.v5.yml logs --tail=80 kafka postgres
tail -n 100 .fintel-v5/logs/stock-stream.log
tail -n 100 .fintel-v5/logs/news-stream.log
tail -n 100 .fintel-v5/logs/stock-producer.log
tail -n 100 .fintel-v5/logs/news-producer.log
tail -n 100 .fintel-v5/logs/supervisor.log
```

Inspect counts in PostgreSQL without printing credentials:

```bash
.venv-v5/bin/python - <<'PY'
from fintel_v5.db import connect
with connect() as c:
    for table in ['stock_observations','stock_metrics','news_articles','article_symbols','audit_batches','dead_letters']:
        print(table,c.execute('SELECT count(*) FROM '+table).fetchone()[0])
PY
```

Validate the chart with a company having both market/news data, and with a company having no news. Verify historical news never appears at current ingestion time. Verify closing hours and stale indicators. Stop, restart, and compare counts. For stress testing, use isolated topics/database and measure lag, memory, CPU, NLP throughput, input/output reconciliation, recovery and error rates; do not flood real Yahoo/RSS services. Capture measured results rather than assuming throughput. Keep dashboard port private. No production authentication/TLS, external backups, HA Kafka, official calendar automation, multi-provider failover or enterprise deployment hardening included; these require separate validation and configuration.

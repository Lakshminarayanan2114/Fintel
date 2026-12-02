# FinTel V5 — Codespaces

This branch (`fintel-v5`) contains the new implementation. Start with [README_V5.md](README_V5.md) for setup, execution, testing and troubleshooting. Coding agents must also read [AGENTS.md](AGENTS.md). The following original README describes the preserved V4 implementation, not the V5 runtime.

---

# Fintel — Final Pipeline

This repository contains an end-to-end local financial intelligence pipeline for Indian market data and financial news. It combines RSS ingestion, Kafka, Spark, Bronze/Silver/Gold data layers, PostgreSQL, and a Streamlit dashboard.

## Pipeline architecture

```mermaid
flowchart LR
    RSS[RSS news feeds] --> NP[News producer]
    NP -->|Kafka| NB[Bronze news consumer]
    NB --> BP[Bronze Parquet]
    BP --> SN[Silver news processing]

    YF[Market data API] --> KP[Stock producer]
    KP -->|Kafka| SS[Stock Silver]

    SN --> NORM[Gold news normalizer]
    NORM --> NG[Normalized news stream]
    SS --> SD[Stock Delta table]
    SD --> GOLD[Gold V4]
    NG --> GOLD
    GOLD --> PG[PostgreSQL]
    PG --> DASH[Streamlit dashboard]
```

## Active implementation

The active local orchestration is the V4 implementation:

- `Final_Pipeline/main_v4.py` — application launcher.
- `Final_Pipeline/gold/gold_job_v4.py` — three Gold processing streams.
- `Final_Pipeline/gold/news_normalizer.py` — Silver news to Gold news bridge.
- `Final_Pipeline/gold/gold_storage.py` — PostgreSQL persistence.
- `Final_Pipeline/config/database.py` — PostgreSQL connection and table verification.
- `Final_Pipeline/dashboard/app.py` — PostgreSQL-backed Streamlit dashboard.

Gold V1–V3 files remain in the repository for historical reference only.

## Component summary

### News ingestion

- Polls RSS feeds and applies financial/company filtering.
- Deduplicates articles using persistent article state.
- Publishes new events and snapshots to Kafka.
- Replays failed Kafka publications from a local buffer.
- Writes Bronze news as Parquet files.

### Silver news

- Reads and validates new Bronze files.
- Cleans HTML and extracts ticker symbols.
- Performs exact and semantic deduplication.
- Runs sentiment analysis with FinBERT and embedding models.
- Writes article-level Silver data, ticker-level data, and dead-letter records.

### Stock ingestion

- Fetches Indian stock observations from configured upstream sources.
- Publishes cached latest prices to the `stock-prices` Kafka topic.
- Reads Kafka through PySpark Structured Streaming.
- Writes valid observations to a Delta Silver table.
- Sends invalid records to quarantine.

### Gold V4

The Gold V4 process generates:

- `gold_stock_metrics` — completed stock windows.
- `gold_news_sentiment` — article-symbol sentiment rows.
- `gold_sentiment_price` — stock windows enriched with news values.
- `gold_alerts` — sentiment and price-drop alerts.
- `gold_audit` — micro-batch audit records.

Gold V4 writes directly to PostgreSQL. Legacy file-based or Delta Gold outputs are not overwritten.

## Strengths

- Clear Bronze, Silver, and Gold separation.
- Kafka decoupling between producers and consumers.
- Exact and semantic news deduplication.
- Persistent checkpoints and replayable local state.
- Separate V4 checkpoints and output lineage.
- Quarantine/dead-letter handling.
- PostgreSQL-backed dashboard output.
- Batch, streaming, and audit structures are modular.

## Important limitations

1. Gold V4 currently uses a batch-time PostgreSQL lookup for news enrichment. It is not a true Spark event-time stream-stream join despite the earlier README terminology.
2. Late news can leave previously written stock windows without a later reconciliation pass.
3. Alerts are upserted but old alert rows are not removed when conditions become false.
4. PostgreSQL startup checks table names only; it does not validate every column, constraint, type, or migration.
5. No versioned database migration system is included.
6. Silver staged outputs are renamed sequentially, so a crash can leave partial output before the commit marker is written.
7. Stock Kafka sends are queued without broker acknowledgments.
8. Stock Silver starts at `latest` offsets when no checkpoint exists.
9. Spark, Delta, Kafka connector, Python, and package versions differ across service requirements.
10. Kafka and database security settings are not TLS/authentication-complete.
11. Dashboard history uses fixed row limits rather than server-side pagination.
12. End-to-end integration and crash-recovery test coverage is limited.

## Recommended improvements

### Correctness

- Implement a real Spark stream-stream join or accurately document the PostgreSQL as-of design.
- Reprocess recent stock windows when late news arrives.
- Reconcile and resolve stale alerts.
- Add PostgreSQL migrations and complete startup schema validation.
- Make Silver staged writes and checkpoint updates atomic.

### Reliability

- Add Kafka delivery acknowledgments, retry/backpressure handling, and dead-letter metrics.
- Add configurable stock replay offsets such as `earliest` or `latest`.
- Add normalizer manifests and source/content checksums.
- Standardize Spark, Delta, Kafka, PySpark, Java, and Python versions.
- Separate service dependencies into reproducible environments or containers.

### Operations

- Add Docker Compose services for Kafka/Redpanda and PostgreSQL.
- Add `.env.example` and startup secret validation.
- Configure Kafka authentication/TLS and PostgreSQL SSL.
- Add health endpoints or metrics for each stage.
- Remove or clearly archive Gold V1–V3 and legacy dashboard loaders.
- Add CI and end-to-end tests from RSS/Kafka through PostgreSQL.

### Dashboard

- Fix UTC-to-IST timestamp conversion consistently.
- Replace fixed row limits with server-side time filters and pagination.
- Aggregate KPIs in PostgreSQL.
- Add authentication and role-based access control.

## Local prerequisites

- Linux or Windows
- Python 3.11 or 3.12
- Java 17
- Docker
- PostgreSQL
- Kafka or Redpanda
- 8 GB RAM minimum; 16 GB recommended

Example checks:

```bash
python3 --version
java -version
docker --version
```

## Local infrastructure

Start PostgreSQL:

```bash
docker run -d --name fintel-postgres \
  -e POSTGRES_DB=fintel_db \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=fintel \
  -p 5432:5432 \
  postgres:17
```

Start Redpanda:

```bash
docker run -d --name fintel-redpanda \
  -p 9092:9092 \
  redpandadata/redpanda:latest \
  redpanda start \
  --overprovisioned \
  --smp 1 \
  --memory 1G \
  --reserve-memory 0M \
  --node-id 0 \
  --check=false \
  --kafka-addr PLAINTEXT://0.0.0.0:9092 \
  --advertise-kafka-addr PLAINTEXT://127.0.0.1:9092
```

Create topics:

```bash
docker exec fintel-redpanda rpk topic create raw-news-events stock-prices
```

## Environment configuration

Create `Final_Pipeline/.env`:

```dotenv
FINTEL_PG_ENABLED=1
FINTEL_PG_HOST=localhost
FINTEL_PG_PORT=5432
FINTEL_PG_DB=fintel_db
FINTEL_PG_USER=postgres
FINTEL_PG_PASSWORD=fintel
FINTEL_PG_SCHEMA=fintel_gold

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
NEWS_TOPIC=raw-news-events
STOCK_TOPIC=stock-prices

FINTEL_SPARK_MASTER=local[1]
FINTEL_GOLD_TRIGGER=10 seconds
FINTEL_SILVER_NEWS_LOOP_SECONDS=60
```

The PostgreSQL schema must contain the Gold V4 tables and columns before running Gold V4. The repository does not currently include a complete V4 migration runner.

## Install service environments

### Root and Gold environment

```bash
cd /workspaces/Fintel/Final_Pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
pip install delta-spark psycopg[binary] streamlit pandas plotly python-dotenv
```

### Stock Silver environment

```bash
cd /workspaces/Fintel/Final_Pipeline
python3 -m venv .venv-stock
source .venv-stock/bin/activate
pip install --upgrade pip
pip install -r Market_ticker/requirements.txt
```

### Silver News environment

```bash
cd /workspaces/Fintel/Final_Pipeline
python3 -m venv .venv-silver
source .venv-silver/bin/activate
pip install --upgrade pip
pip install -r silver_news/requirements.txt
```

## Run locally

Start each component in a separate terminal.

### News producer

```bash
cd /workspaces/Fintel/Final_Pipeline
source .venv/bin/activate
python news_bronze/producers/news/news_producer.py
```

### News Bronze consumer

```bash
cd /workspaces/Fintel/Final_Pipeline
source .venv/bin/activate
python news_bronze/consumers/news/news_consumer.py
```

### Silver news

```bash
cd /workspaces/Fintel/Final_Pipeline
source .venv-silver/bin/activate
python silver_news/src/run_silver_pipeline.py
```

Process one batch and exit:

```bash
python silver_news/src/run_silver_pipeline.py --once
```

### Stock producer

```bash
cd /workspaces/Fintel/Final_Pipeline/Market_ticker
source ../.venv-stock/bin/activate
python stock_producer.py
```

### Stock Silver

```bash
cd /workspaces/Fintel/Final_Pipeline/Market_ticker
source ../.venv-stock/bin/activate
python silver/stock_silver.py
```

### Gold V4

```bash
cd /workspaces/Fintel/Final_Pipeline
source .venv/bin/activate
python main_v4.py
```

### Dashboard

```bash
cd /workspaces/Fintel/Final_Pipeline
source .venv/bin/activate
streamlit run dashboard/app.py
```

Open `http://localhost:8501`.

## Recommended startup order

1. PostgreSQL
2. Kafka or Redpanda
3. Bronze news consumer
4. News producer
5. Silver news service
6. Stock Silver
7. Stock producer
8. Gold V4
9. Dashboard

## Operational notes

- Do not delete Spark checkpoints or Delta folders during active processing.
- Preserve Silver commit markers and processed-file state for resume behavior.
- Use separate V4 checkpoint directories when changing the Gold data model.
- Review the V4 PostgreSQL tables before exposing the dashboard externally.
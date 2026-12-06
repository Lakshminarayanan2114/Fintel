# FinTel V6 demonstration

Use the four-core simulation with cached ProsusAI FinBERT, exact-only news deduplication, delta-rs stock and news Silver writes, and committed-Silver quote serving. The dashboard labels the simulation prices and displays timestamps in IST.

## Preflight

From the project directory, check the existing services before starting anything.

```bash
pgrep -af '^python[^ ]* -m fintel_v6.supervisor$'
docker ps --filter name=fintelv6 --format '{{.Names}} {{.Status}}'
curl --fail http://127.0.0.1:8501/_stcore/health
.venv-v6/bin/python -m fintel_v6.verify
```

Use the private Codespaces port 8501. With one healthy supervisor, use the existing session. If recovery is needed, stop the old supervisor gracefully and wait for it to exit. Start either existing Docker container that is stopped, then run the validated profile. Keep the existing data, topics, databases and checkpoints.

The verification command also checks the two-second Silver target. It can exit with status 1 while the services are healthy. Use its freshness and backlog lines alongside the HTTP check.

```bash
V6_EXTERNAL_INFRA=true HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false \
V6_DELTA_RS_NEWS=true V6_DELTA_RS_STOCK=true V6_DIRECT_STOCK_QUOTES=true \
V6_SCHEDULER_POOLS=false \
SPARK_MASTER_OVERRIDE='local[4]' bash scripts/run-v6-complete.sh
```

Allow Kafka recovery and model warmup. Check the runtime log for `ALL 10 STREAMING QUERIES STARTED`, then wait for processed quotes to catch up. The HTTP health check can pass before Spark is ready.

## Walkthrough

1. Open **Dashboard** with **RELIANCE** selected. Point out the dotted **Producer preview** and solid **Processed price** lines. Preview points come from the actual GBM producer after durable outbox insertion. Processed points come from committed Silver and tend to arrive in batches.
2. Search a listed equity. In validation, **ITC** had an available verified headline and **BRITANNIA** was an uncached search. Show the symbol switch and the quote status. Time the first preview, processed price and eligible verified headline separately. If a provider is unavailable or no eligible article exists, show the status and continue the price walkthrough.
3. Explain the news inventory. Recent verified news, historical news and pending verification have separate views. The publisher publication timestamp controls recency.
4. Show **Provisional Gold correlation** while prices update. Its open window uses processed price bars and available verified sentiment. If no eligible sentiment exists, it still shows price movement.
5. In **Analytics**, show available finalized windows. Gold uses five-minute windows with one-minute slides and a ten-minute event-time watermark. Use the completed replay evidence for a predictable example of a four-minute-late article and its five finalized windows.
6. In **Audit**, show **silver_stock** and **silver_news_trigger** for full-trigger timings. **silver_news** measures the callback. The [performance report](PERFORMANCE_V6.md) records the measured limits for this Codespace.

The sustained run measured stock and news Silver at 11.50 s and 6.33 s P95. An uncached BRITANNIA preview appeared in 8.66 s and the first processed quote in 29.56 s. Plan to use the labeled preview during the first part of the walkthrough while the processed trace catches up.

## Isolated Gold replay

Schedule this before or after the live walkthrough to give the replay the full four cores. Stop the simulation supervisor gracefully and keep Kafka and PostgreSQL running. The command creates its own local database, topics and checkpoint directory. It advances event time using fixture clock records.

```bash
HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false V6_DELTA_RS_NEWS=true V6_DELTA_RS_STOCK=true \
SPARK_MASTER='local[4]' .venv-v6/bin/python scripts/replay-v6-fixture.py
```

Confirm the five matching finalized Delta and PostgreSQL windows, then restart the simulation with the preflight command. Confirm one supervisor, HTTP 200 and both Docker services running. Keep all ports private.

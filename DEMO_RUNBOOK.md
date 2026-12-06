# FinTel V6 optimized presentation runbook

## Important status

The new profile is a candidate, not a measured SLA pass. Previous full-load
P95 was 11.50 s stock and 6.33 s news, with saturated CPU. The new
transactional Bronze writer and single-pass serving bars need validation.
Do not present those historical timings as results of this profile.

## Tonight: validate in simulation

Stop the existing supervisor gracefully, wait for its engine and producers
to exit, and pull with `git pull --ff-only origin fintel-v6-codespace`.
Never delete checkpoints, Delta data, Kafka topics or PostgreSQL data.

```bash
cd /workspaces/Fintel
source .venv-v6/bin/activate
python -m compileall -q fintel_v6 scripts
python -m pytest tests_v6 -q
```

Optional but recommended before starting the presentation run: isolated
accelerated event-time fixture using real FinBERT and the new writer/bars.
Keep the existing infrastructure running; stop the simulation supervisor first.

```bash
mkdir -p ~/fintel-logs
set -o pipefail
HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false V6_DELTA_RS_BRONZE=true \
V6_DELTA_RS_NEWS=true V6_DELTA_RS_STOCK=true V6_ARROW_STOCK_BARS=true \
V6_DIRECT_STOCK_QUOTES=true SPARK_MASTER='local[4]' \
NLP_CPU_THREADS=1 RAYON_NUM_THREADS=2 ARROW_IO_THREADS=2 \
python scripts/replay-v6-fixture.py --model-workload \
  2>&1 | tee ~/fintel-logs/v6-optimized-replay.log
```

The fixture uses its own database, topics and checkpoint directory; its
accelerated event clock does not prove live provider latency.

Start the full candidate profile using the original checkpoint directories:

```bash
V6_RUN_MODE=sim HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false \
bash scripts/run-v6-complete.sh 2>&1 | tee ~/fintel-logs/v6-optimized.log
```

Wait for all 10 streaming queries to start and recovery to catch up.
Open a second terminal for the health check and warmed benchmark.

```bash
cd /workspaces/Fintel
source .venv-v6/bin/activate
curl -fsS http://127.0.0.1:8501/_stcore/health
set -o pipefail
LIVE_TICK=false python scripts/benchmark-v6.py --seconds 180 --interval 15 --require-sla \
  | tee ~/fintel-logs/v6-optimized-benchmark.jsonl
```

Exit 1 means at least one observed gate failed or lacked evidence. Inspect
the final JSON line. Repeat a 30-minute warmed run if the short comparison
is healthy. The gates are not a substitute for replay, reconciliation,
browser, and actual provider tests.

## Presentation mode

Use `V6_RUN_MODE=auto` rather than `sim` in the launcher to choose at
startup using the existing IST market calendar (weekday 09:15–15:30,
excluding configured NSE_HOLIDAYS). The mode is fixed until a graceful
restart. Populate the actual provider credentials and holiday calendar in
the private .env.v6 file. Simulation and live data/checkpoints are separate.
Live publishing every 100 ms does not mean the provider supplies new quotes
at that frequency; repeated snapshots of the same observation are deduplicated.

## Reversible fallback

If the new writer or serving projection fails, gracefully stop the supervisor
and restart with these flags. No checkpoint or table reset.

```bash
V6_RUN_MODE=sim HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false \
V6_DELTA_RS_BRONZE=false V6_ARROW_STOCK_BARS=false \
bash scripts/run-v6-complete.sh
```

The new Bronze writer uses the existing streaming query UUID and batch ID
as Delta transaction identity. Stock serving retains its existing additive
SQL commit guard. Keep the existing Spark shuffle partition setting.

---

## Previous demonstration reference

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

# FinTel V6 — dynamic NSE market and news streaming

**Engineering candidate for user acceptance, not a certified performance release.** V5 and main are preserved. The local and Codespaces branches share the V6 code; only deployment defaults differ.

## 1. Layout and processing

- common: official equity registry, NIFTY 50 subscriptions, providers, durable SQLite outbox, configuration and DB schema.
- bronze: Kafka to immutable Delta, including source payload, partition, offset and ingestion time.
- silver: stock validation and watermark-based event-id dedup; news validation, trusted publishers, exact hash dedup, optional MiniLM + cosine/FAISS HNSW (only for sufficiently large candidate sets), FinBERT.
- gold: independent 5-minute/1-minute sliding stock and news aggregations, 10-minute event-time watermarks, then actual streaming join of finalized window streams; Delta output. PostgreSQL serving includes latest prices, minute bars, samples, news, preliminary alerts and joined Gold windows.
- audit: per-stage batch timings, counts, state and watermark metrics, durable local audit spool, PostgreSQL mirror. Unknown counts remain null.
- dashboard: search any listed equity, no all-company bulk queries, active page only, bounded refresh, simulation/live labels and IST display.

Live and simulated modes use different Kafka topics, PostgreSQL schemas and Delta/checkpoint paths. Clock records advance quiet streams; they are internal control records, not securities or news. Historical news is retained for viewing, not treated as a fresh trading signal. Final windows can take at least the watermark delay to appear; immediate views are served from Silver.

## 2. Prerequisites

Python 3.11 (64 bit), Java 17, sufficient disk for Python wheels, Hugging Face models and Delta, Docker + Docker Compose, network access to official NSE CSVs, RSS, Maven and configured market providers. Windows native Spark may need a correctly configured Hadoop/winutils environment; if it fails, use WSL2 Linux with the shell scripts. Use only trusted binaries. No CUDA required; CPU profile is the default.

Stop V5 before starting V6 (ports 9092, 5432 and 8501 can conflict). Use a fresh clone or separate worktree; do not delete V5 checkpoints. A venv is generated separately per machine, not committed.

## 3. Windows/local

    git clone --branch fintel-v6-local https://github.com/Lakshminarayanan2114/Fintel.git Fintel-v6-local
    cd Fintel-v6-local
    powershell -ExecutionPolicy Bypass -File scripts/setup-v6.ps1

Edit .env.v6 before starting. Replace CHANGE_ME in both database URL and PostgreSQL password with your own password (percent-encode reserved URI characters). Use LIVE_TICK=false first, set provider API key only for live mode. If local PostgreSQL already runs, set DATABASE_URL to its real user/password/database, and set the PowerShell environment variable EXTERNAL_POSTGRES=true to start only Kafka. If Kafka is also running, V6_EXTERNAL_INFRA=true skips Compose; configure KAFKA_BROKER.

    powershell -ExecutionPolicy Bypass -File scripts/start-v6.ps1

Open http://127.0.0.1:8501. Ctrl+C stops processes; allow shutdown to finish. To stop only V6 Compose services without deleting data:

    docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 down

## 4. Codespaces

Create a codespace from the fintel-v6-codespace branch (not main or V5). If opening an old codespace, use a clean workspace; do not overwrite local changes. The devcontainer supplies Python, Java and Docker; run:

    bash scripts/setup-v6.sh

Edit .env.v6. For all-cloud mode use the bundled Postgres and Kafka:

    bash scripts/start-v6.sh

Open private forwarded port 8501 in the Ports panel. For hybrid mode (cloud ETL + your laptop PostgreSQL), use section 5.

## 5. Codespace to local PostgreSQL (hybrid)

Run on your laptop, NOT inside Codespaces. PostgreSQL should listen on laptop loopback 127.0.0.1:5432. Create a dedicated database and login role in pgAdmin (e.g. fintel_v6); give that role permission to create schemas in the database. Do not expose PostgreSQL publicly or disable authentication.

    gh auth login
    gh codespace list
    gh codespace ssh -c YOUR_CODESPACE -- -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -R 127.0.0.1:15432:127.0.0.1:5432

Keep that terminal open. Reverse forwarding is required: ordinary Codespaces port forwarding goes in the opposite direction. The GitHub CLI supports passing SSH flags after --. Availability depends on organizational network policy and SSH forwarding permissions. If blocked, use bundled cloud Postgres or an approved private network, not an exposed DB port.

In Codespace .env.v6 set:

    DATABASE_URL=postgresql://YOUR_USER:YOUR_URL_ENCODED_PASSWORD@127.0.0.1:15432/fintel_v6

Test from Codespace after venv setup:

    source .venv-v6/bin/activate
    python -c "from fintel_v6.common.db import migrate; migrate(); print('POSTGRES OK')"
    EXTERNAL_POSTGRES=true bash scripts/start-v6.sh

This starts Kafka in Codespaces, writes to your laptop database, and the cloud dashboard reads it through the tunnel. pgAdmin on the laptop uses port 5432, not 15432. The app creates fintel_v6_sim or fintel_v6_live. If you want to run Streamlit on the laptop instead, install the local branch, set its DB URL to port 5432 and the same LIVE_TICK mode, then use the local venv to run:

    python -m streamlit run fintel_v6/dashboard.py

Do not start a second ETL against the same schema/checkpoints. Keep the laptop awake and the tunnel connected.

## 6. Operational profiles

Default local: 55 active slots (NIFTY 50 plus recent requested equities, with priority), 3 partitions, local[3], 3g JVM, 4 shuffle partitions, stock cap 1000 offsets/trigger, news cap 16, one-second target trigger. For an overloaded machine, reduce ACTIVE_LIMIT temporarily to 13 or 25 for a constrained smoke run and record that it is not full NIFTY 50 mode. Higher caps are not automatically faster. On Codespaces the separate example profile increases Spark slots and JVM memory for a suitable machine; choose based on actual free RAM. Existing Kafka topic partition counts are not changed automatically.

LIVE_TICK=false: GBM 100 ms nominal per active symbol, initialized using last completed session's actual open and close (no invented fallback if provider fails). LIVE_TICK=true: IndianAPI, Yahoo Finance, then Economic Times if mapped. 100 ms publication does not mean exchange quotes update that fast. LIVE_POLL_SECONDS sets upstream refresh. Repeated observations have stable IDs; invalid/late data and duplicates are accounted separately. Real traded volume is only stored where available; missing live volume stays null. Keep simulation separate and never treat it as real market evidence.

News polls each tracked company every 600 seconds; a fresh search schedules priority fetch independent of periodic cadence. RSS publisher identity and company relevance are validated. Unverified or blacklisted sources are rejected in Silver while Bronze remains intact. RSS summaries are not full publisher articles. No guarantee that any provider covers every equity. New search requests can load cached results immediately, then data updates progressively; an external API timeout, Kafka backlog, model warmup or unavailable article can exceed 10 seconds. Do not hide that.

FinBERT defaults to ProsusAI/finbert (three-class checkpoint; set FINBERT_PATH to a compatible local sentiment checkpoint). MiniLM defaults to all-MiniLM-L6-v2; set MINILM_PATH for offline model directories. The default pandas UDF performs batched sentiment inference. Models load once per Python worker; warmup is best effort. The per-company vector index is rebuilt from recent canonical Silver vectors. FAISS HNSW retrieves candidates; exact cosine checks and simple financial fact guards follow. Small candidate sets use NumPy. Recall is approximate and bounded to 48h / 50,000 vectors; similar does not prove duplicate. A semantic budget breach or full Silver news batch >= 2000 ms latches semantic processing OFF in the mode-specific semantic-disabled.txt file. Subsequent batches retain exact hash and FinBERT. It does not interrupt a running model inference or guarantee future batches meet 2 seconds. Inspect audit; only while stopped, remove that latch to re-enable an experiment. Set SEMANTIC_ENABLED=false for the exact-only baseline. FINBERT_PANDAS_UDF=false is an optional CPU driver baseline, not the default spec path.

## 7. Tests and acceptance

    python -m compileall -q fintel_v6
    python -m pytest -q tests_v6

The lightweight tests cover source matching, registry parsing, positive deterministic GBM, snapshot IDs and cosine/fact checks. CI runs these checks on pushes. They do not prove that live upstream calls, Spark streaming, Delta, Postgres, tunnel, or latency work in your environment.

First run simulation. Wait for model warmup and ALL STREAMING QUERIES STARTED. Observe price movement on Dashboard. Search an inactive NSE equity; measure search-to-first-price and search-to-first-classified-news separately from fetch-to-Silver. Repeat with live credentials during a market session. Measure p50/p95/max and input counts, not just one fast sample. Compare semantic ON vs OFF using the same workload and a fresh isolated dataset, preserving evidence of failures. Audit has silver_news (callback) and silver_news_trigger (Spark full trigger). A breach disables semantic processing; the target is still unverified until controlled testing. For Gold, verify actual joined rows and a controlled 4-minute late article; allow watermark advance, count unique observations, and query Delta not only PostgreSQL. Verify broker disconnect/recovery, duplicate handling and resume without deleting state. No causal sentiment/price claim is justified by a correlation or synthetic run.

Useful SQL (select the correct schema):

    SET search_path TO fintel_v6_sim;
    SELECT stage,status,count(*),round(avg(duration_ms)::numeric,1),
           round(max(duration_ms)::numeric,1)
    FROM batch_audit GROUP BY stage,status ORDER BY stage;
    SELECT * FROM gold_join ORDER BY window_start DESC LIMIT 20;
    SELECT * FROM latest_market ORDER BY event_time DESC LIMIT 20;
    SELECT * FROM provider_status ORDER BY updated_at DESC LIMIT 20;

Data is under .fintel-v6/sim or live. Kafka retention is 72h in Compose. Delta retention/compaction, resource usage and long-duration stress must be monitored; no destructive cleanup is automated. Do not delete checkpoints, Delta logs or outbox state during a run. Credentials and generated data are ignored by Git. Report the first stack trace and audit output if a test fails.

## 8. Specification traceability and limitations

Five-minute sliding / one-minute slide / ten-minute watermark implemented in Gold; actual Spark join present. No same-window news is carried forever. Delta and PostgreSQL outputs are separate. Simulation includes price/volume/timestamps. Raw Bronze includes rejected sources. Kafka runs KRaft instead of ZooKeeper, with default three partitions and RF1. The original rubric requires measured under-two-second Silver, broker recovery, 4-minute delayed news, and a queryable correlation demonstration. Those acceptance checks remain outstanding until tested. This version is a candidate, not a claim of all rubric tests passing.


## Complete dashboard profile (Codespaces)
Stop preview mode before starting. Change Codespace machine to at least 4 cores / 16 GB if available; keep existing storage and .env.v6. Pull the branch, run unit tests, then run `bash scripts/run-v6-complete.sh`. This uses all ETL stages and Pandas UDF sentiment inference. The existing stateful checkpoints and stock serving checkpoint are retained. The combined news/Gold serving query uses a new checkpoint and idempotently rebuilds its SQL projections; old checkpoints remain on disk. `python -m fintel_v6.verify` reports persisted outputs and observed Silver performance for the latest run. It is not an end-to-end SLA certification. A 10-minute watermark means finalized Gold windows lag incoming prices; absent matching news is not a zero/neutral sentiment. Discovered unverified links never enter classified tables or Gold. Use `V6_ALLOW_SMALL_MACHINE=true` only for constrained diagnostics. 

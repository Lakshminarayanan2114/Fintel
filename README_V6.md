# FinTel V6 — dynamic NSE market and news streaming

**Acceptance status** · The four-core, 30-minute Arrow simulation maintained 50/50 Nifty coverage and ended with zero Kafka backlog. Full-trigger Silver P95 was 11.50 s for stock and 6.33 s for news. Chromium showed an uncached preview in 8.66 s, its processed price in 29.56 s and a separate available verified headline in 7.09 s. The two-second Silver and ten-second cold processed-price targets remain open. [Measured acceptance](PERFORMANCE_V6.md) · [Demo runbook](DEMO_RUNBOOK.md)

## 1. Layout and processing

- common: official equity registry, NIFTY 50 subscriptions, providers, durable SQLite outbox, configuration and DB schema.
- bronze: Kafka to immutable Delta, including source payload, partition, offset and ingestion time.
- silver: stock validation and watermark-based event-ID deduplication. News applies publisher timestamp verification, relevance checks, exact deduplication and FinBERT classification. The news decision table coordinates the search and Bronze replay paths. MiniLM matching is optional.
- gold: independent 5-minute/1-minute sliding stock and news aggregations, 10-minute event-time watermarks, then actual streaming join of finalized window streams; Delta output. PostgreSQL serving includes latest prices, minute bars, samples, news, preliminary alerts and joined Gold windows.
- audit: per-stage batch timings, counts, state and watermark metrics, durable local audit spool, PostgreSQL mirror. Unknown counts remain null.
- dashboard: Dashboard, Analytics and Audit tabs query PostgreSQL. Headline sentiment and finalized windows use processed data. The selected price can use a labeled preview of a stock event already inserted into the outbox. Discovery rows carry a separate status. Timestamps display in IST.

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

    docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 stop

## 4. Codespaces

Create a codespace from the fintel-v6-codespace branch (not main or V5). If opening an old codespace, use a clean workspace; do not overwrite local changes. The devcontainer supplies Python, Java and Docker; run:

    bash scripts/setup-v6.sh

Edit .env.v6. For all-cloud mode use the bundled Postgres and Kafka:

    bash scripts/run-v6-complete.sh

For temporary diagnostics on a smaller Codespace with healthy, existing private infrastructure:

    V6_EXTERNAL_INFRA=true bash scripts/run-v6-complete.sh

Use Ctrl+C to stop. Wait for the supervisor to report shutdown before restarting against the same checkpoints. From another terminal:

    curl --fail http://127.0.0.1:8501/_stcore/health
    .venv-v6/bin/python -m fintel_v6.verify

Open private forwarded port 8501 in the Ports panel. For hybrid mode (cloud ETL + your laptop PostgreSQL), use section 5.

The supervisor reports PostgreSQL, Kafka and the NSE registry separately while starting. For Kafka, it checks that each configured data partition has a leader and an in-sync replica. After an unclean Codespace stop, inspect the existing broker logs for retained-log recovery. The readiness budget defaults to 600 seconds and can be adjusted with `V6_INFRA_TIMEOUT_SECONDS`. An API version-negotiation warning during broker startup can be followed by successful negotiation after recovery.

After downloading the required model revisions, set `HF_HUB_OFFLINE=1` to load those cached weights without reaching Hugging Face during startup. Keep the health endpoint on loopback and port forwarding private.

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

    python -m streamlit run fintel_v6/dashboard.py --server.address 127.0.0.1

Do not start a second ETL against the same schema/checkpoints. Keep the laptop awake and the tunnel connected.

## 6. Operational profiles

Default local: 55 active slots (NIFTY 50 plus recent requested equities, with priority), 3 partitions, local[3], 3g JVM, 4 shuffle partitions, stock cap 1000 offsets/trigger, news cap 16, one-second target trigger. The active limit has a floor of 51 to retain every NIFTY 50 constituent and one search slot. The remaining slots are for recent searches. Higher caps are not automatically faster. On Codespaces the separate example profile increases Spark slots and JVM memory for a suitable machine; choose based on actual free RAM. Existing Kafka topic partition counts are not changed automatically.

LIVE_TICK=false: GBM 100 ms nominal per active symbol, initialized using last completed session's actual open and close (no invented fallback if provider fails). LIVE_TICK=true: IndianAPI, Yahoo Finance, then Economic Times if mapped. 100 ms publication does not mean exchange quotes update that fast. LIVE_POLL_SECONDS sets upstream refresh. Repeated observations have stable IDs; invalid/late data and duplicates are accounted separately. Real traded volume is only stored where available; missing live volume stays null. Keep simulation separate and never treat it as real market evidence.

News polls each tracked company every 600 seconds. A fresh selection gets a reserved RSS fetch worker. It queries the company name and ticker separately in parallel, preserving both responses in the raw outbox. RSS publisher identity and company relevance are checked before classification. Unverified links can appear in discovery. The Silver ledger records rejected entries, and Kafka and Bronze retain the raw payloads. Provider availability and article coverage vary by company.

Eligible search articles enter a durable priority queue in the same SQLite transaction as the raw outbox rows. The engine drains this queue independently of the normal Spark backlog, one article per queued company per pass. One PostgreSQL decision per symbol and content hash coordinates both paths. It stores genuine model results and reserves a single Kafka source position for the canonical Silver row. The priority worker projects the article to PostgreSQL immediately. The ordinary Kafka → Bronze → Silver → Gold path reuses the decision when the delivery arrives. Gold still uses publication time and its own watermark. A priority retry after SQL commit preserves the first availability timestamp.

Each completed priority RSS response reaches the outbox even if a parallel query is still pending. The Kafka sender keeps unresolved requests in flight and removes SQLite rows only after acknowledgment. Producer-session idempotence covers Kafka client retries. Replay after an interrupted process uses durable event identities, Delta transaction IDs and the PostgreSQL serving ledger.

The engine warms ProsusAI/finbert once and reuses durable inference decisions. FinBERT-only mode is the default. It deduplicates by normalized headline, canonical URL and article identity for both priority search and regular Silver. Set `SEMANTIC_ENABLED=true` to load all-MiniLM-L6-v2 and enable semantic matching. Semantic candidates are scoped to the company and publication window. Set `FINBERT_PATH` or `MINILM_PATH` for compatible local checkpoints and `MODEL_DEVICE` to override automatic device selection. Upgrades import recent decisions from existing Silver once per checkpoint lineage.

## 7. Tests and acceptance

    python -m compileall -q fintel_v6
    python -m pytest -q tests_v6

The lightweight tests cover source matching, registry parsing, positive deterministic GBM, snapshot IDs and cosine/fact checks. CI runs these checks on pushes. They do not prove that live upstream calls, Spark streaming, Delta, Postgres, tunnel, or latency work in your environment.

First run simulation. Wait for model warmup and ALL STREAMING QUERIES STARTED. Observe price movement on Dashboard. Search an inactive NSE equity; measure search-to-first-price and search-to-first-classified-news separately from fetch-to-Silver. Repeat with live credentials during a market session. Measure p50/p95/max and input counts, not just one fast sample. Compare semantic ON vs OFF using the same workload and a fresh isolated dataset, preserving evidence of failures. Audit has silver_news (callback) and silver_news_trigger (Spark full trigger). The callback and trigger each have independent two-second counters for nonempty batches. For Gold, verify actual joined rows and a controlled 4-minute late article; allow watermark advance, count unique observations, and query Delta not only PostgreSQL. Verify broker disconnect/recovery, duplicate handling and resume without deleting state. No causal sentiment/price claim is justified by a correlation or synthetic run.

Record sustained latency, lag, coverage and resource use with `.venv-v6/bin/python scripts/benchmark-v6.py --seconds 1800 --interval 30`. Start sampling after checkpoint recovery and measure `silver_stock` and `silver_news_trigger` for the full-trigger target. The news callback separately reports collection, decision resolution and Delta write timing. See [V6 optimization progress](PERFORMANCE_V6.md) for measured comparisons and acceptance results.

The demonstrated profile sets `V6_DELTA_RS_STOCK=true` and `V6_DELTA_RS_NEWS=true`. Stock still uses PySpark for parsing, the ten-minute watermark and event-ID deduplication. Its Arrow callback appends to the same Silver Delta table with the checkpoint's query UUID as the transaction ID. After stopping the supervisor, `V6_DELTA_RS_STOCK=false` selects the native stock sink on the same checkpoint. Keep the existing shuffle partition count when switching.

The CI fixture uses a PostgreSQL database whose name starts with `fintel_ci`, Kafka topics whose names start with `fintel-ci-`, and a fresh directory with `ci-fixture` in its name. The fixture sends a classified article four minutes behind the latest news event time, restarts from the same checkpoints, resends duplicate events, and checks five matched windows and exact counts in PostgreSQL. Use unique fixture resource names for every invocation. The CI workflow supplies the environment variables and runs the fixture with `.venv-v6/bin/python scripts/smoke-v6.py`.

### Prior four-core Codespace measurements · 6 December 2026

The final simulation used 4 logical CPUs, a 3 GiB Spark heap, and a Codespace with approximately 15 GiB of usable RAM. The controlled restart reused the Kafka topics, PostgreSQL schema, Delta tables, and checkpoints. All 50 Nifty companies remained pinned with stored prices, and PostgreSQL recorded a successful RSS fetch for each.

The six-minute measurement used 13 SQL samples spanning 360.25 seconds. Kafka acknowledged 195,029 stock-topic records (541.4/s), and Bronze consumed 200,147 (555.6/s), including retained records and clock messages. Sampled stock Kafka backlog stayed at zero. News Bronze consumed 2,833 records (7.86/s) and reduced its Kafka backlog from 26,438 to 24,657. News Silver consumed 498 records (1.38/s). A separate checkpoint snapshot found a 458-version Bronze-to-Silver gap for news and a one-version gap for stock. A Delta version gap is a commit count, not a record count.

| Six-minute measurement | Nonempty batches | Median | P95 | Max | At least 2 s |
|---|---:|---:|---:|---:|---:|
| Stock Silver full Spark trigger | 26 | 13.24 s | 21.46 s | 28.53 s | 26 |
| News Silver callback | 25 | 13.16 s | 17.21 s | 20.63 s | 25 |
| News Silver full Spark trigger | 25 | 14.34 s | 20.52 s | 23.09 s | 25 |
| Priority classification and PostgreSQL projection | 102 | 1.03 s | 2.76 s | 3.67 s | 11 |

The priority path processed 141 inputs and projected 108 canonical article results during that interval. Its timing starts when the queue worker takes a batch and excludes RSS, queue wait, and browser refresh. The newest processed market event was 23.6–128.5 seconds old across the 13 samples. All 50 Nifty prices were within 30 seconds of the sample time in two samples. Gold stock windows increased from 8,510 to 8,975. The normal simulation reported zero matched Gold rows during the measurement.

The isolated Gold fixture confirmed a genuine four-minute-late article reached PostgreSQL via priority classification before Kafka ingestion. On the original checkpoints, its two Kafka deliveries produced two Bronze records, one canonical Silver record with a FinBERT prediction and a 384-dimensional MiniLM embedding, one exact duplicate, and five matching Gold rows with ten ticks and one article per window. Direct Delta and PostgreSQL reads agreed. A separate outbox fixture retained a queued event during broker connection refusal and delivered it once after the sender restarted with the working broker, using its own Kafka topic. The running broker remained available.

The search diagnosis found producer previews disabled by the old complete launcher and priority fetches entering the ordinary outbox and Spark backlog. The company-name query returned 55 HAL entries, of which 13 passed the publisher and relevance checks in a standalone comparison. The combined RSS query returned fewer entries, so priority collection now runs the company-name and ticker queries separately. A warm HAL browser retest showed a price preview in 1.25 seconds and a classified headline in 1.61 seconds. The final sweep below started with uncached, non-prefetched symbols and reconciled the visible price and article link against PostgreSQL for the selected symbol.

| NSE equity | Time to price preview | Time to classified headline |
|---|---:|---:|
| DIXON | 11.26 s | 10.99 s |
| FEDERALBNK | 7.66 s | 7.36 s |
| BANDHANBNK | 7.78 s | 8.17 s |
| INDUSTOWER | 7.46 s | No trusted relevant RSS result |
| GODREJPROP | 6.48 s | 6.75 s |
| ASTRAL | 6.75 s | No trusted relevant RSS result |

Five of six prices and three of four available classified headlines appeared within ten seconds. The Chrome harness measured from Enter to visible output and used a 24-second observation window. The price figures are labeled simulated producer previews. These results do not establish a ten-second guarantee.

Chromium verified Dashboard, Analytics, Audit, and company-name result selection. Streamlit health returned HTTP 200 on loopback port 8501. `python -m fintel_v6.verify` returned 1 because the two-second Silver target failed. The supervisor remained running in detached simulation mode. Fourteen unit tests passed. Measurement artifacts are in `~/fintel-logs`, including `v6-browser-reconciled.jsonl`, `v6-final-sustained-summary.log`, `v6-priority-delta-reconciliation.log`, `v6-outbox-recovery.log`, and `v6-final-verify.log`.

### Earlier Codespace measurements · 6 December 2026

The Codespace exposed two logical CPUs, 7.8 GiB of RAM, no swap and approximately 18 GiB of free disk before validation. Cached-model standalone CPU timings measured during the integration run were 30.734 s cold and 89.1 ms warm for FinBERT, and 6.130 s cold and 54.1 ms warm for MiniLM. Cold timings include model initialization. MiniLM timing also includes importing Sentence Transformers.

The initial isolated run passed Kafka → Bronze → Silver → Gold → PostgreSQL. Direct Delta and PostgreSQL reads agreed on five finalized windows, each with ten ticks and one classified four-minute-late article. The first nonempty stock Silver trigger took 6.818 s. A control-only news microbatch took 8.072 s in the callback and 8.920 s end to end, with zero model inference.

The one-article fixture batch took 32.648 s in the callback and 33.230 s end to end with the two-action inference path. With inline inference it took 18.989 s and 19.745 s respectively. Each timing represents one batch on the same machine. Worker startup also varied between runs, so these measurements do not isolate the speedup from removing the Spark action. Both fixture runs used exact-only news deduplication.

The six-minute simulation run used the existing checkpoints with a 1.5 GiB Spark heap. All 50 Nifty constituents initialized from provider reference prices. Kafka acknowledged 174,776 stock-topic records at a mean of 479.3 records/s over the producer reporting intervals. Bronze read 319,976 stock-topic records. The reported broker backlog fell from 1,829,320 to 1,651,104 records. PostgreSQL held 919 finalized stock windows and three classified articles at shutdown. It held zero matched Gold rows in this run and zero prices fresher than 30 seconds at the final sample. The SUZLON provider initialized 0.56 s after the request registered in PostgreSQL. The dashboard received no new processed price within 90 seconds.

| Nonempty Silver measurement | Batches | P95 | Max | At least 2 s |
|---|---:|---:|---:|---:|
| Stock Spark trigger | 7 | 57.519 s | 62.626 s | 7 |
| News callback | 4 | 69.705 s | 71.838 s | 4 |
| News Spark trigger | 4 | 129.249 s | 140.231 s | 4 |

The load run processed retained backlogs with concurrent queries. Its timings and the small isolated fixture timings represent different workloads. The loaded run's existing semantic latch remained in place, so these figures do not measure the cost of enabling MiniLM under load. The supervisor recorded a stopped run, and the cgroup recorded no OOM kills during the measured run.

The private Streamlit health endpoint returned HTTP 200. AppTest exercised Dashboard and Audit against the simulation database, and Analytics rendered the matched isolated Gold chart and tables. The three classified links returned HTTP 200 at Google News. Publisher landing pages were unverified. A standalone Yahoo fallback returned a last-session observation outside market hours. An isolated PostgreSQL connection-refusal test retried and recorded a single serving commit despite replay. Open-market live operation, GPU acceleration, and Kafka interruption recovery were unverified.

The restart test exposed a Spark 3.5 Gold join state error caused by different inferred nullability for the same columns. The repair checks column names, types and ordering against the stored key and value layouts, then applies a nullability workaround only in the Gold join's SQL session. The existing failed fixture resumed on its original checkpoints, preserved one canonical news article and ten served ticks after duplicate replay, and produced five matched windows. Spark can log its native nullability diagnostic while this checked recovery proceeds.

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

Five-minute sliding / one-minute slide / ten-minute watermark implemented in Gold; actual Spark join present. No same-window news is carried forever. Delta and PostgreSQL outputs are separate. Simulation includes price/volume/timestamps. Raw Bronze includes rejected sources. Kafka runs KRaft instead of ZooKeeper, with default three partitions and RF1. The original rubric requires measured under-two-second Silver, broker recovery, 4-minute delayed news, and a queryable correlation demonstration. The fixture verifies late-news correlation. The latency and recovery results depend on the tested workload, runtime and provider conditions.


## Complete dashboard profile (Codespaces)
Stop preview mode before starting. The reference benchmark profile uses 4 cores and 16 GiB. Run `bash scripts/run-v6-complete.sh` with the existing storage and environment. The launcher selects simulation mode and uses local[4] and a 3 GiB heap on the four-core profile. It uses smaller settings on machines with fewer cores. It retains all Nifty 50 subscriptions, enables previews, and advances Gold watermarks with clock records. A filesystem lock guards against a second Linux supervisor using the same mode and data directory. The combined news and Gold serving query uses an independent checkpoint and can rebuild its SQL projections idempotently. Stock serving keeps its checkpoint because its SQL counters are additive. For a backlog-only run, set `V6_REPLAY_ONLY=true` when invoking `bash scripts/start-v6.sh`. The verifier reports persisted outputs and observed Silver timings for the latest run. Finalized results follow the event-time watermark, with a missing value in windows that have no matching news.

The four-core complete profile reads up to 256 news offsets per Bronze trigger and up to 16 Bronze news files per Silver trigger. Gold triggers every 15 seconds and the stock reject stream every 60 seconds. Override these settings with `NEWS_MAX_OFFSETS_OVERRIDE`, `NEWS_MAX_FILES_OVERRIDE`, `GOLD_TRIGGER_SECONDS` and `STOCK_REJECT_TRIGGER_SECONDS`. Trigger cadence is independent of the five-minute window, one-minute slide and ten-minute watermark. Keep the state partition count from the existing checkpoints.

## Publisher verification and news freshness

RSS dates are discovery metadata. The news producer writes each raw delivery to Kafka before it schedules publisher verification. Normal and search work have separate bounded worker pools. Publisher requests use HTTPS, reviewed domains, bounded redirects, cached robots rules and connection/read deadlines. The verifier accepts a publisher's article metadata or an explicitly labelled publication date with a known time zone. Redirect links that stay opaque, disallowed pages, missing dates and conflicting publisher publication dates stay in pending verification.

Set `NEWS_PUBLISHER_POLICY` to a JSON object mapping additional reviewed hostnames to an IANA time zone, or to `null` to require an explicit timestamp offset. For example, `{"publisher.example":"Asia/Kolkata"}` is a configuration shape. Review publisher identity and publication metadata before adding a domain. The default policy includes MarketsMojo and Kalkine. A domain entry allows verification of a publisher page. FinTel still checks the original page, company relevance and publication evidence before classification.

`news_publications` preserves the RSS publication, original publication, modification, discovery, verification and processing clocks alongside the original URL and news category. The publisher-verification delivery is a distinct Kafka record with the same article identity. Silver and priority serving use the same PostgreSQL canonical decisions and transaction rules. Raw-only deliveries receive a pending outcome without issuing HTTP calls from Spark. FinBERT predictions and MiniLM embeddings are attached to eligible canonical items. Semantic matching is bounded by publication time, article category and changed numeric facts.

The selected quote panel shows the latest verified news from the last 24 hours. The panel may use a labelled 72-hour fallback on market closures and the day following a closure. Configure `NSE_HOLIDAYS` with official holiday dates. Verified older articles appear in historical news. Pending evidence and news already stored before publisher verification remain outside the verified latest-news view. Analytics displays the verified signal at its first available time and includes the publication time in the article details.

Gold still uses five-minute publication-time windows, a one-minute slide and a ten-minute watermark. Each window accepts an article only when verification and Silver processing completed by the window end. Existing Delta tables and checkpoints are retained. Earlier aggregated Gold sentiment remains stored and the dashboard hides it from the verified correlation view at the verification cutover.

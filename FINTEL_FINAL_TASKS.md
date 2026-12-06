# FinTel V6 — bounded completion tasks

Workspace: `/workspaces/Fintel`; branch: `fintel-v6-codespace`; last reported HEAD: `00a4d2f`. There are existing uncommitted improvements. Backup: `~/fintel-logs/recovery-20261206-114610`. Latest preflight: 28 unit tests passed in 15.12 s, compilation and diff checks passed. Do not revert or overwrite the unfinished work. No services were running at the last diagnostic; check current state before launch.

## Fixed contract (all tasks)

- Keep Kafka → raw Bronze Delta → Silver → genuine Gold Delta/PostgreSQL → Streamlit; retain all ticks, nominal 100 ms cadence, Nifty 50 plus dynamic NSE search, IST, existing audits and checkpoints.
- Keep verified publisher dates, freshness/relevance filtering, actual ProsusAI FinBERT, and durable exact deduplication. MiniLM/cosine/FAISS are optional; default off if the measured trade-off is beneficial or necessary. Preserve nullable embedding schema and replay identities.
- Maintain the user's satisfactory news-search experience (≤10 s under healthy provider conditions). Separate producer preview, processed stock, provisional and finalized Gold. Graph refresh target 1–2 s; processed price age target <2 s; provisional correlation target 2–5 s after eligible inputs. No invented news/sentiment or false freshness.
- Gold: 5-minute windows, 1-minute slide, 10-minute watermark. Preserve late event-time correlation and distinguish historical/retrospective analysis from actionable as-of signals. Do not weaken watermarks to make the UI look fast.
- No new features, unrelated refactors, full-repo rereads, new infrastructure, destructive resets, dependency changes without evidence, secret output, public ports or pushes. Use existing services privately, one supervisor, isolated test namespaces and controlled restarts. Local commits only for validated coherent changes; preserve unrelated dirty files.

## Working method (minimize context)

Run only the requested task. Read targeted `git diff` and relevant functions, not whole logs or entire repository. Follow direct imports/call sites only if needed. Use `PERFORMANCE_V6.md` relevant sections as existing baseline; don't repeat historical benchmarks. Capture verbose output to `~/fintel-logs/`; surface summary/tail on failure only. Do not suppress failures or weaken tests. Use targeted tests after edits, one full unit suite at task boundary. Use short warmed comparisons (same inputs/profile) for iterations; reserve 30-minute full-load run for Task 05. If blocked, record exact cause and stop that task rather than repeatedly retrying. No arbitrary claim of success from callback timing alone.

After each task append a short entry to `FINTEL_PROGRESS.md`: task ID, files changed, tests/exit codes, before/after metrics, status PASS/PARTIAL/BLOCKED, exact next action, commit (if any), remaining risks. Keep each entry ≤200 words plus a small metric table. End with the same concise summary. Preserve existing report; update its acceptance results only with evidence.

## Task 01 — FinBERT-only path

Scope: `fintel_v6/silver/index.py`, `news_decisions.py`, `news.py`, `.env.v6.example` (under the appropriate directories), and relevant tests. Inspect actual flag and constructor usage; find the priority decision call site and launcher/config only if needed.

1. Validate the existing uncommitted semantic changes. Use existing `SEMANTIC_ENABLED` setting if available. With off, do not load MiniLM or FAISS, build embeddings or calculate cosine similarity. Retain persistent FinBERT, canonical URL/article identity/normalized headline exact dedup scoped correctly to symbols; preserve shared priority and Silver decisions, verification, schema compatibility and idempotency.
2. Test off/on with the same isolated verified, genuinely new, classifiable inputs; warm models separately and avoid cache contamination. Measure decision/inference latency, full trigger if available, CPU/RAM and duplicate behavior. Existing cached or zero-news batches are not an inference benchmark. Default off if useful for target; document loss of semantic duplicate coverage. Do not delete old embeddings or checkpoints.
3. Check targeted and full unit suite. Report measured savings and remaining Silver latency; don't start Task 02 automatically.

## Task 02 — Silver latency

Scope: `fintel_v6/silver/stock.py`, `silver/news.py`, `common/spark.py`, `common/scheduler.xml`, `engine.py`, `audit/progress.py`; launcher, tests or benchmark only when needed. Review the interrupted scheduler and Delta write changes first.

Existing warmed baseline: full-trigger P95 stock 15.11 s / news 12.78 s, median host CPU 99.7%, news Delta write P95 8.38 s, decision P95 18 ms (no newly verified articles). Earlier sustained P95 15.24/15.35 s. Profile addBatch, scheduling, Delta commit and redundant actions; prioritize the stock path and shared CPU contention, not additional news features. Run controlled short warmed comparisons, change one main variable at a time. Preserve state layout, offsets, all ticks, transactional idempotency and required layers. If changing Delta writer, demonstrate checkpoint/replay, atomicity and schema compatibility in an isolated fixture first. Target full-trigger <2 s for every nonempty batch; report P50/P95/P99/max, violations, throughput, backlog and freshness. No progress by merely shrinking batches while lag grows. If CPU or runtime overhead remains dominant, report concrete evidence and a minimum hardware experiment, not an untested promise.

## Task 03 — Stock display

Scope: `common/producer.py`, `common/preview.py`, `gold/serving.py`, `dashboard.py` under `fintel_v6/`; inspect related SQL/indexes only as needed. Preserve real GBM generation. Use existing atomic symbol-specific fragment, query only required recent samples, avoid full-page rerenders and stale cross-symbol quotes. Browser-test new symbol and existing symbol, actual timestamps, 1–2 s graph updates; measure preview and processed price separately. Do not simulate chart movement in the UI or label previews as processed.

## Task 04 — Gold correlation

Scope: `fintel_v6/gold/job.py`, `provisional.py`, `serving.py`, `dashboard.py`, existing integration fixture. Validate existing uncommitted provisional module before adding anything. Show processed stock movement even when no eligible news exists. Incremental provisional results use eligible verified sentiment and processed ticks, with explicit provisional label. Keep real finalized stateful join; test four-minute late arrival, no-lookahead actionable view, duplicate replay, no-news case and actual matched Delta/PG records. Use an isolated replay fixture for quick Gold demonstration, not falsified publisher dates or changed production watermark.

## Task 05 — Final acceptance

Scope: `scripts/benchmark-v6.py`, `scripts/smoke-v6.py`, `scripts/replay-v6-fixture.py`, `fintel_v6/verify.py` if present, `PERFORMANCE_V6.md`, `README_V6.md`. Run regression/integration, private Streamlit browser validation, recovery and one warmed 30-minute full-load simulation. Record actual full-trigger and end-to-end timings separately, P50/P95/P99/max, violation counts, input/output tick reconciliation, news and stock lag, verification queue, CPU/RAM/disk, 50/50 coverage, dynamic search and correlation. Report any unsatisfied gate honestly. Open-market live mode remains unverified until a genuine live test. Leave a healthy simulation running if validated. No new features or repeated full benchmarks without a reason.

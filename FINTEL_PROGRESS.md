# FinTel V6 progress

## Task 01 — FinBERT-only path · PASS

Changed `fintel_v6/silver/news_decisions.py` and added `tests_v6/test_finbert_only.py`. Kept the existing default-off setting. Exact mode skips optional model calls, preserves stored decision and replay identities, and shares symbol-scoped headline, URL and article-ID checks with priority news.

Each mode used a fresh process, database and Delta directory. After separate warmups, each processed four matching batches of 12 new verified fixture articles using real ProsusAI FinBERT and the same Spark writer. CPU includes the fixture writer and Spark. RSS values are sampled. This was a Bronze Delta-to-Silver test.

| Metric | MiniLM on | MiniLM off |
|---|---:|---:|
| Full trigger P50 / P95 / P99 / max | 1.683 / 1.999 / 2.017 / 2.021 s | 1.306 / 1.346 / 1.350 / 1.351 s |
| Decision P95 | 961 ms | 405 ms |
| Inputs per trigger-second | 7.03 | 9.27 |
| CPU time | 17.95 s | 15.31 s |
| Python / process-tree peak RSS | 993 / 2,034 MiB | 914 / 2,169 MiB |

Exact duplicates and symbol isolation passed in both modes. The semantic paraphrase became canonical with MiniLM off. Targeted suite 13 passed and full suite 29 passed, both exit 0. Compilation, diff check and both benchmarks exited 0.

Shared-load Silver remains unverified after this change. Prior warmed stock/news P95 was 15.11/12.78 s. Profile shared Spark load when Task 02 is authorized. No commit created. [Benchmark logs](/home/vscode/fintel-logs/task01-20261206)

## Task 02 — Silver latency · PARTIAL

Changed `common/spark.py` to skip unused JVM calls with pools disabled and `silver/news.py` to audit the selected writer. Four warmed 180-second runs reused the same checkpoints, with FinBERT-only and 50/50 Nifty coverage. News arrivals varied. None produced a new canonical article.

| Profile | Stock P50/P95/P99/max s · ≥2 s | News P50/P95/P99/max s · ≥2 s | Stock/news inputs/s |
|---|---|---|---|
| Original | 7.66/10.61/11.45/11.66 · 20/20 | 6.07/10.13/12.68/13.31 · 18/18 | 497.58/0.10 |
| Pools | 8.64/11.27/13.24/13.73 · 20/20 | 6.84/9.95/11.30/11.64 · 17/17 | 507.87/0.10 |
| Pools + Arrow | 9.32/14.09/19.43/20.77 · 17/17 | 3.19/4.78/5.66/5.88 · 18/19 | 488.42/2.12 |
| Arrow only | 9.86/13.39/13.42/13.43 · 16/16 | 3.19/4.19/4.24/4.26 · 18/19 | 458.14/3.01 |

Arrow-only news write P95 fell from 8.10 to 0.77 s. Both Kafka lags ended at zero. Stock watermark drops were zero. Newest processed price age P95 rose from 34.78 to 38.32 s. Median CPU was 99.7–99.8%, with under 0.01 idle core in both resource samples. Next capacity experiment: six dedicated vCPUs with four Spark slots.

Writer schema, atomicity and checkpoint replay passed. Unit suite 29 passed, compile and diff checks exited 0. Arrow-only remains running with supervisor PID 128436, Streamlit HTTP 200, and both Docker services up on loopback. No commit created. [Evidence](/home/vscode/fintel-logs/task02-20261206)

## Task 03 — Stock display · PARTIAL

Added an idempotent quote projection in `gold/serving.py` from committed Silver Delta, separate from Spark minute-bar accounting. `dashboard.py` refreshes the symbol-specific chart every 1.25 s with independently labeled preview and processed traces. `common/spark.py` uses Hadoop raw local reads with the existing delta-rs news writer to resolve a stale checksum at restart without resetting either checkpoint.

| Full-load profile | Stock Silver P95 | News Silver P95 | Newest processed price age P95 |
|---|---:|---:|---:|
| Baseline, last 120 s of recovery comparison | 19.62 s | 6.86 s | 50.26 s |
| Fast quotes, same relative 120 s | 19.80 s | 5.19 s | 41.98 s |
| Fast quotes, four slots, stable 120 s | 12.08 s | 3.50 s | 28.99 s |
| Fast quotes, three slots, stable 120 s | 13.15 s | 4.40 s | 24.92 s |

Selected four slots for lower Silver latency and GBM scheduling jitter (15 vs 337 ms P95 of batch P95s). Both stable runs covered 50/50 with zero closing Kafka lag and ~99.8% CPU. Four-slot quote projection P95 was 1.06 s. Optimized Chromium preview gaps had 1.20–1.28 s medians and 2.49–2.72 s P95s, with no sampled chart disappearance. PIIND preview arrived in 7.53 s. RELIANCE, PIIND and TORNTPOWER prices matched committed Silver. Both two-second processing and freshness targets remain open. Next benchmark stock `addBatch` CPU and state writes with dedicated capacity. FinBERT-only and delta-rs remain enabled. Focused test and 30-unit suite exited 0. No commit. [Evidence](/home/vscode/fintel-logs/task03-20261206)

## Task 04 — Gold correlation · PASS

Extended `scripts/smoke-v6.py` to exercise the existing provisional query and compare finalized Delta and PostgreSQL windows. Isolated replay passed through Kafka, Bronze, Silver, the genuine Gold stream-stream join and PostgreSQL. The fixture exercised no-news price movement, provisional verified sentiment before finalization, an earlier as-of view with no look-ahead, and a four-minute-late article. After restart and duplicate delivery, exactly five 5-minute windows at 1-minute slides matched between Delta and PostgreSQL. Each contained 10 ticks and one article. The 10-minute watermark was preserved. Finalized PostgreSQL projection took 77 ms for the five fixture windows, separate from watermark progression.

Replay and 30 unit tests exited 0. No commit. Live full-load provisional latency remains unverified, and the provisional price view uses current materialized bars. Next, measure provisional and finalized latency separately during the sustained acceptance run. [Evidence](/home/vscode/fintel-logs/task04-20261206)

Resumed one four-slot simulation (supervisor PID 147951). Streamlit returned HTTP 200, Kafka and PostgreSQL were up on loopback, and 50/50 Nifty equities had prices under 60 s old. Chromium showed the VOLTAS preview in 5.98 s and the first processed price in 58.07 s during restart recovery. Preview updates had a 1.38 s median gap with no sampled chart disappearance. VOLTAS and RELIANCE processed prices matched Silver. [Final checks](/home/vscode/fintel-logs/task04-20261206)


## Task 02/03/05 — Optimized presentation candidate · PARTIAL

Baseline preserved at 8193ed5. Added opt-in transactional Arrow Bronze stock writes, single-pass Arrow serving bars with the existing SQL commit guard, thread-pool limits in the complete launcher, launch-time market mode selection, and commit-time Silver freshness metrics. Added raw-offset/payload replay and minute-bar regression tests. The benchmark now reports strict nonempty-trigger and commit-age gates, actual canonical/FinBERT activity, throughput and all-symbol freshness. Existing Gold window/join, watermark, producer cadence, checkpoints and audits remain in place.

GitHub source updates are pushed. Runtime compilation, regression tests, isolated replay, checkpoint-switching and full-load measurements are **not yet executed** on this candidate. Use the updated DEMO_RUNBOOK.md. Do not claim the <2 s SLA from code inspection or the historical isolated results.


## Task 02/05 — Six-query hybrid candidate · PARTIAL

Added Python Kafka-to-Bronze workers with fsynced pending offset manifests and Delta application transaction recovery; added incremental committed-Delta serving workers with PostgreSQL transaction guards. PySpark Silver and stateful Gold are unchanged. Hybrid mode is opt-in (V6_HYBRID=true). Old Spark Bronze and serving checkpoints remain on disk but become stale after hybrid ownership begins; do not switch back on the same data without reverse migration. Run read-only hybrid_preflight and isolated replay before migrating existing data. Stock serving migration refuses partial source versions or unacknowledged SQL commits. New regression tests cover Bronze migration and pending manifest recovery.

Source pushed; compilation, unit tests, isolated integration, actual checkpoint migration and sustained latency are not yet verified. Strict per-batch <2 s and Gold matched output remain acceptance gates, not claims. Use the existing four-core machine with original shuffle partitions.

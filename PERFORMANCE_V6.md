# FinTel V6 optimization progress

## Baseline

The starting checkout was `fintel-v6-codespace` at `01b73bb`, with 4 logical CPUs, 15.6 GiB of RAM and approximately 14 GiB free in the workspace. The previous README benchmark reported stock and news Silver full-trigger P95 of 21.46 s and 20.52 s and a final Kafka news lag of 24,657. The existing 14 unit tests passed before any changes.

The archived 14:07:30–14:37:31 IST simulation log (`~/fintel-logs/pipeline-20261206-083149.log`) adds a longer baseline. It excludes earlier startup records and uses inclusive percentiles over the logged successful nonempty triggers.

| Stage | Batches | Input rows | P50 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| Silver stock full trigger | 196 | 962,044 | 8.12 s | 13.50 s | 17.54 s | 28.75 s |
| Silver news full trigger | 163 | 3,244 | 9.96 s | 14.77 s | 20.78 s | 24.97 s |
| Silver news callback | 163 | 3,244 | 8.19 s | 12.41 s | 18.96 s | 23.77 s |
| Bronze stock | 332 | 960,368 | 4.72 s | 9.42 s | 13.10 s | 16.83 s |
| Bronze news | 339 | 21,239 | 4.59 s | 8.96 s | 13.41 s | 16.86 s |

In this interval, observed stock Kafka lag fell from 44,734 to zero and news lag fell from 25,252 to 14,266. The archived log lacks per-stage system telemetry.

The fresh baseline resumed the existing simulation at 14:55:48 IST on 6 December 2026. PostgreSQL replayed WAL after the Codespace interruption. Kafka logged an unflushed-segment recovery in a retained market partition while it was loading 75 partitions. Client ApiVersions attempts were reset by the broker until service startup. The same client succeeded approximately 130 seconds after both containers started. The engine started all ten Spark queries at 15:00:56 IST. Initial nonempty triggers include state reload, dependency resolution and model initialization. Warm measurements use separate time bounds.

## Iterations

- Added Spark trigger phase timings and Silver news callback timings for collection, decision resolution and Delta writes. The first instrumented news batch (20 inputs, no new canonical items) spent 0.32 s collecting, 0.55 s resolving and 14.03 s writing Delta. The complete trigger took 18.74 s. The next three batches spent 12.57–16.42 s in the write. The measured path spent much more time in Spark and Delta than resolving news decisions.
- Indexed the news outbox's existing expiry predicate. SQLite changed from a table scan to an index range scan. In 100 no-expiration checks on a copy of 58,962 retained delivery IDs, median went from 3.73 ms to 0.0034 ms and P95 from 7.18 ms to 0.004 ms. This isolates query execution on an in-memory copy and excludes insertion and file I/O.
- Consolidated the selected-company quote, provider state and latest classified article into one SQL call. For RELIANCE, 20 sequential calls to the old two-query path took 90.30 ms median and 152.11 ms P95 including connections. The replacement took 41.91 ms median and 58.27 ms P95. Server execution plans showed cache hits and less than 1 ms total execution time in both paths. The new fragment also surfaces the last processed observation while a preview is displayed.
- Split readiness diagnostics by dependency, added Kafka partition-leader and ISR checks, and made readiness stop-aware. Retained volumes and checkpoints are used throughout. The Kafka client still negotiates its supported protocol against the running KRaft broker.
- Routed the small Silver news ledger through Spark's Arrow DataFrame creation. The transaction ID, batch ID, schema and Delta sink path are unchanged. The isolated integration fixture checks a real MiniLM embedding, a semantic near duplicate, exact duplicate replay, and the four-minute-late FinBERT result in the Gold join. Candidate benchmark follows the fresh baseline.

## Reproduce the sustained sample

Start the private simulation according to the V6 README. Wait for all ten queries to start and for startup recovery to settle. Then run the sampler from a separate terminal.

```bash
.venv-v6/bin/python scripts/benchmark-v6.py --seconds 1800 --interval 30 > fintel-v6-benchmark.jsonl
```

The sampler follows one supervisor run and reports stage status, P50/P95/P99/max, input and output totals, full-trigger threshold counts, Kafka lag, processed Nifty coverage and freshness. CPU, memory, disk counters and pressure are host-wide. It reports delivery rates for the sampling window and excludes warmup outside that window. Preserve failed rows and use the stage names `silver_stock` and `silver_news_trigger` for the full-trigger SLA.

## Fresh six-minute baseline

The sampler ran 15:02:31–15:08:31 IST after the baseline engine had been active for 90 seconds. Configuration was local[4], 3 GiB heap, 64 maximum news Kafka offsets per Bronze trigger, four maximum Bronze news files per Silver trigger, and five-second Gold triggers. Browser testing shared the Codespace during most of this interval.

| Stage | Nonempty batches | Inputs/s | P50 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| Silver stock full trigger | 24 | 490.03 | 13.29 s | 19.61 s | 20.87 s | 21.09 s |
| Silver news full trigger | 22 | 1.22 | 15.18 s | 21.97 s | 22.49 s | 22.62 s |
| Silver news callback | 22 | 1.22 | 12.90 s | 18.97 s | 19.61 s | 19.76 s |
| Bronze stock | 41 | 511.94 | 7.55 s | 15.19 s | 18.99 s | 20.67 s |
| Bronze news | 40 | 6.94 | 8.25 s | 14.69 s | 19.80 s | 21.41 s |

Silver news phase P95 values were 1.94 s collecting, 0.19 s resolving, and 17.66 s writing. The phase percentiles are calculated independently. The 13 host CPU samples ranged from 99.8% to 100%, and used memory ranged from 7.76 to 8.67 GiB. Workspace disk use increased by approximately 51 MiB. The Spark JVM GC counter grew by 2.43 s in 60 s, with no full GC. Stock Kafka lag remained zero and news Kafka lag decreased from 17,199 to 15,519. One of 13 samples had all 50 processed Nifty prices within 30 seconds. All 13 samples had stored Nifty prices. The news Bronze-to-Silver Delta version difference was 655 in a checkpoint snapshot during this interval. This difference counts log versions.

Urgent RSS now persists each completed response to the raw outbox and the eligible subset to the priority queue immediately. In a five-run controlled comparison with a 60 ms company request and a 500 ms ticker request, the first delivery moved from 507.82 ms median to 65.26 ms. Both result sets still completed and the median total remained 508.37 ms. This test measures coordination under a fast and a slow response with simulated request durations.

## Recovery iteration

The first controlled Kafka pause exposed a sender crash. One queued input survived on disk, but `KafkaProducer.close()` raised a flush timeout inside the retry handler. The queue still held the record 45 seconds after the broker resumed. Keeping the client alive restored delivery on the next attempt. That run delivered the interrupted control three times because the sender submitted new requests while the first send was unresolved.

The final recovery test paused the private broker for 15 seconds with the simulation supervisor stopped. It used a new isolated Kafka topic and SQLite directory. The event remained pending during the interruption. With idempotence enabled and unresolved futures kept in flight, the same sender drained the queue after resume. The consumer read exactly two records, one control from before the interruption and one from during it. Kafka producer idempotence applies within a producer session, and durable replay after a process restart still uses existing downstream event identities and serving commit keys.

The first Arrow fixture run reproduced a control-only schema edge case. Pandas inferred an absent embedding column as float, which also broke PySpark's row fallback. Building the frame from explicit field values preserves null arrays and integer Kafka offsets. The follow-up fixture passed Kafka through PostgreSQL and restarted on the same checkpoints. Reads of Delta log actions and active Parquet files verified 11 stock deliveries to 10 unique Silver ticks, three news deliveries to one canonical FinBERT result, one exact duplicate and one MiniLM semantic duplicate, and five Gold rows containing ten ticks and one article each. PostgreSQL matched the fixture counts. The isolated full-trigger stock observations were 3.16, 3.39 and 4.48 s. Isolated news triggers ranged from 1.13 to 4.70 s. The smallest news trigger was a warm, one-record batch.

The optimized experiment keeps the four execution slots and original state partition count. It uses 256 news offsets per Bronze trigger and 16 Bronze files per news Silver trigger to test sustained drain. Gold runs on a 15-second trigger and the stock reject stream on a 60-second trigger to reduce scheduling and commit frequency. These settings preserve checkpoint paths, event-time watermarks and window definitions. The four-core complete launcher now uses the tested values. The baseline can be reproduced with `NEWS_MAX_OFFSETS_OVERRIDE=64 NEWS_MAX_FILES_OVERRIDE=4 GOLD_TRIGGER_SECONDS=5 STOCK_REJECT_TRIGGER_SECONDS=30`.

## First six warmed minutes of the optimized profile

The same-duration comparison ran 15:17:53–15:23:53 IST with browser traffic and retained checkpoints. RSS arrivals differed between the two intervals. The runtime settings and code changes were deployed together, so this full-pipeline comparison measures the combined effect.

| Stage | Nonempty batches | Inputs/s | P50 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| Silver stock full trigger | 28 | 528.70 | 11.68 s | 19.56 s | 21.96 s | 22.56 s |
| Silver news full trigger | 30 | 27.81 | 10.73 s | 16.13 s | 18.52 s | 19.44 s |
| Silver news callback | 31 | 28.73 | 8.17 s | 13.60 s | 16.05 s | 17.09 s |
| Bronze stock | 50 | 529.62 | 6.64 s | 12.69 s | 15.43 s | 16.18 s |
| Bronze news | 52 | 36.78 | 6.14 s | 11.38 s | 16.49 s | 19.60 s |

The news Kafka lag decreased from 18,073 to 5,060, versus a reduction of 1,680 records in the baseline window. Stock lag remained zero. The news Delta version difference fell from 638 to 527. All 50 Nifty processed prices were within 30 seconds in eight of 13 samples versus one of 13 baseline samples.

News write P95 fell from 17.66 s to 11.29 s while Silver completed more than 22 times as many inputs per second. News decisions P95 increased to 4.09 s with larger batches. Spark `addBatch` P95 was 15.17 s for stock and 13.83 s for news. Every observed nonempty Silver trigger still exceeded two seconds. The stock P95 barely changed and stock P99 increased. CPU remained 99.9–100%, with 3.03 s of additional JVM GC in a 60-second sample and no full GC.

The isolated fixture rendered the FinBERT article and five matched Gold sentiment points in Chromium against a temporary loopback-only Streamlit app. The optimized simulation rejected a second supervisor launch, and all infrastructure bindings and Streamlit health were verified on loopback.

## Browser acceptance

An early optimized sweep caught a previous symbol's processed quote momentarily visible under a new symbol heading. Those ambiguous observations were excluded. The one-second fragment now sends the symbol, current quote, latest processed quote and headline in one HTML element. The final Chromium sweep selected ten previously uncached, non-prefetched listed equities. Quote timestamps had to follow Enter and each classified headline URL had to match that symbol's PostgreSQL record with an availability time after Enter. The observation window was 40 seconds. Times are in seconds.

| Symbol | Producer preview | Processed price | Classified headline |
|---|---:|---:|---:|
| ABB | 10.15 | — | 10.15 |
| ARE&M | 8.35 | 37.34 | 8.35 |
| BAJAJHLDNG | 7.11 | 31.87 | No trusted result |
| BALKRISIND | 6.40 | 26.48 | 6.40 |
| BOSCHLTD | 5.08 | 22.25 | 5.08 |
| CESC | 5.27 | 32.14 | 5.27 |
| IRCTC | 8.32 | 32.31 | 8.32 |
| JKCEMENT | 7.05 | 26.31 | 7.25 |
| JUBLFOOD | 6.45 | 30.77 | No trusted result |
| JYOTHYLAB | 7.21 | 19.42 | No trusted result |

Nine of ten previews and six of seven available classified headlines arrived within 10 seconds. None of the ten processed price results met 10 seconds, and one was outside the observation window. Among observed results, preview P50/P95/P99/max were 7.08/9.34/9.99/10.15 seconds, processed price values were 30.77/35.32/36.93/37.34 seconds, and classified headline values were 7.25/9.61/10.04/10.15 seconds. Missing observations are excluded from percentiles and included in requirement counts.

Chromium also selected TCS by company name, visited Dashboard, Analytics and Audit, and measured document width equal to the 390 px viewport. Both the simulation pages and the isolated Gold chart ran without a Streamlit exception.

## Sustained four-core result

Run `8a83f815ece94d29ab1a982a1e9e67ba` ran from 15:17:53 to 15:47:53 IST after warmup. It used the current four-core complete launcher settings and the retained simulation checkpoints. The 61 samples spanned 1,800 seconds.

| Stage | Nonempty batches | Inputs/s | P50 | P95 | P99 | Max | At least 2 s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Silver stock full trigger | 195 | 536.71 | 8.29 s | 15.24 s | 20.37 s | 22.56 s | 195 |
| Silver news full trigger | 191 | 39.35 | 8.01 s | 15.35 s | 19.44 s | 22.42 s | 191 |
| Silver news callback | 192 | 39.54 | 5.90 s | 12.88 s | 16.11 s | 18.33 s | 190 |
| Bronze stock | 328 | 535.31 | 4.98 s | 9.87 s | 14.56 s | 16.64 s | 325 |
| Bronze news | 228 | 16.00 | 5.42 s | 10.78 s | 15.41 s | 21.52 s | 228 |
| Priority news callback | 90 | 0.05 | 0.92 s | 1.67 s | 1.91 s | 1.95 s | 0 |

Kafka acknowledged 964,490 stock-topic records (535.83/s) and 10,981 news-topic records (6.10/s) in the time bounds. The stock Kafka lag was zero in all samples. The news lag went from 18,073 to zero in 10 minutes 30 seconds. Subsequent RSS bursts peaked at 1,516 sampled pending records and cleared before the end. News Silver caught up to the Bronze Delta source position at 22 minutes 30 seconds and ended aligned. The nonempty Silver trigger and callback boundaries differ by up to a batch because their start and completion times are recorded separately. Two RSS provider failures were recorded. There were no Silver failures in the measured interval.

All 61 samples contained stored prices for 50 listed Nifty constituents. All 50 were within 30 seconds of their event time in 50 samples. The newest processed price age ranged from 12.14 s to 48.07 s, with median 24.93 s and P95 38.80 s. The normal simulation finalized stock windows and had no qualifying joined news window. The isolated fixture exercised genuine Gold correlations through Delta, PostgreSQL and Streamlit.

Host CPU utilization was 99.1–100% with a 99.8% median. Used memory ranged from 7.42 to 9.52 GiB and the cgroup recorded no OOM event. Workspace disk use increased from 17.37 to 18.21 GiB. Host counters increased by 4.27 GiB read and 22.61 GiB written. In a 45-second interval, Spark consumed 2.58 core-equivalents, other tracked application processes used 0.35, Kafka and PostgreSQL used 0.11 combined, and the host averaged 0.008 idle core. I/O wait averaged 0.004 core in that interval. Short-lived and other host work account for the remaining CPU time.

The last five minutes after news Silver caught up still showed full-trigger P95 of 12.26 s for stock and 11.62 s for news. These limits persisted with both Kafka topics at zero lag at the verification snapshot and with the dedicated priority callback below two seconds. Under saturated CPU, the largest measured Spark phase was `addBatch`, including the Delta write and related execution work. For the next sizing test, six dedicated vCPUs would allow four Spark slots and two vCPUs for the rest of the measured host load. The minimum capacity that can meet the two-second target remains unmeasured.

In the closed 25-minute event interval from 15:19:00 to 15:44:00 IST, the Bronze and Silver Delta tables contained the same 732,750 unique Nifty tick IDs. PostgreSQL counted the same ticks across 1,250 one-minute bars covering all 50 names. Per-symbol gaps had P50/P95/P99/max of 100.00/111.29/159.18/966.47 ms. Per-symbol minute bars contained 561–596 ticks, with a median of 588. The nominal 100 ms cadence experienced scheduling jitter under load.

## Acceptance status

| Requirement | Result |
|---|---|
| Continuously track the 50 Nifty names | All 50 had processed prices throughout the 61 simulation samples. Times within 30 seconds occurred in 50 samples. |
| Search listed equities by ticker or company name | Verified with ten uncached tickers and an additional company-name selection. |
| First visible price and available classified news within ten seconds | Partially met. Preview 9/10, classified news 6/7, processed price 0/10. ABB exceeded ten seconds for both its preview and classified headline. |
| Silver full triggers below two seconds | Failed on all observed nonempty stock and news triggers in the sustained sample. The verifier returned 1. |
| Bounded broker and Delta consumption lag | Stock Kafka sampled lag stayed at zero. News Kafka and the accumulated Bronze-to-Silver news gap cleared. |
| 100 ms simulation and tick preservation | Nominal median cadence was 100 ms with an observed 966 ms maximum gap. All 732,750 Bronze ticks in the closed interval matched Silver and PostgreSQL. |
| Genuine sentiment, deduplication and event-time correlation | Passed with the real models, exact and semantic duplicates, a four-minute-late article and five matched Gold windows. |
| Durable recovery | The isolated Kafka pause resumed without a duplicate delivery in the final test. Graceful shutdown and replay reused the same Spark checkpoints and kept PostgreSQL counts unchanged. |
| Dashboard and operational state | Verified loopback health, one running supervisor, company-name selection, all three tabs and the 390 px layout. The simulation remains running. |

Open-market live provider operation was outside this simulation measurement. Older abruptly interrupted runs can retain their last recorded `RUNNING` row. The latest run, active supervisor and loopback health were checked independently. The raw measurements and test evidence are in `~/fintel-logs/v6-production-readiness-20261206/`.

## Publisher freshness follow-up

The MarketsMojo regression preserves the supplied 4 December RSS value and uses 14 November as the fixture's original publication date. The live Kalkine 522-store article checked by URL returned 3 December 2026 at 17:45 IST as its original publication and 19:27:46 IST as its modification time. The approved direct article produced a canonical positive ProsusAI FinBERT result and a 384-dimensional MiniLM embedding in the isolated database. [Kalkine publisher page](https://kalkinemedia.com/in/news/announcements/avenue-supermarts-nsedmart-expands-reach-with-new-store-launch-in-barabanki-uttar-pradesh)

The isolated Kafka integration preserved a raw pending delivery before verified delivery, classified a canonical article, matched a semantic variant from a different publisher, and exercised exact replay on the same checkpoints. The four-minute-late article contributed to the single window ending after its verification and processing. The four earlier windows stayed clear. All 25 unit tests passed.

The private simulation reopened all ten queries on the original checkpoints and served HTTP health from loopback. Chromium opened the DMART latest, recent, historical and pending sections. SQL recorded eight DMART discoveries and zero verified DMART items in that run. Two sampled Kalkine RSS links exposed no public publisher destination. The direct URL result above is a separate isolated test.

The short runtime sample from 16:03:36 to 16:05:36 IST included the news worker reload. Stock and news full-trigger P95 were 32.26 s over four nonempty stock triggers and 27.16 s over five nonempty news triggers. The sample recorded 305 pending publication verification attempts and zero verified results. Publisher-attempt P95 was 1.52 s. It measures startup and pending work, so it gives no evidence of a ten-second classified-news result or a two-second Silver result. The prior 30-minute results remain the sustained baseline. Updated raw evidence is in `~/fintel-logs/v6-news-freshness-20261206/`.

## Final stock writer experiment · 6 December 2026

The isolated comparison used all 50 Nifty symbols, the same deterministic 100 ms GBM readings, 270,000 ticks to warm Spark's state, and identical arrivals thereafter. Each measured batch carried 5,000 ticks and one duplicate. Both runs kept the existing PySpark parser, validation, watermark and stateful event-ID deduplication. The first measured batch exercised startup and, for Arrow, an injected failure immediately after the durable Delta commit. The table uses the 11 subsequent nonempty triggers in each mode.

| Stock sink | Full-trigger P50 | P95 | Max | Spark addBatch P95 |
|---|---:|---:|---:|---:|
| Native Spark Delta | 1.437 s | 2.185 s | 2.658 s | 1.956 s |
| Arrow and delta-rs | 0.744 s | 0.886 s | 0.889 s | 0.637 s |

The Arrow callback fully consumes the stateful Spark batch. It uses the existing query UUID and batch ID as the Delta application transaction, so a restart can rebuild Spark state without appending the same batch to Delta twice. The fixture reopened the native sink after the Arrow run with the same checkpoint and verified the resulting stock count and transaction version. The production Arrow profile uses Delta file and byte admission limits to bound driver collection during recovery. It leaves the reject stream, Brownian producer, serving and Gold query semantics intact. The comparison measured the stock writer in isolation. The full-pipeline timings below include shared Spark scheduling, Kafka, PostgreSQL and dashboard work.

Both 150-second whole-pipeline comparisons covered 50/50 Nifty names. They used the same Spark slots, checkpoints, 100 ms producer profile and provider settings. News arrival timing and startup recovery varied. The admitted rows in a window can include records generated before its start.

| 150-second comparison | Stock P95 | Stock addBatch P95 | News P95 | Newest processed price age P95 |
|---|---:|---:|---:|---:|
| Native stock sink | 15.05 s | 11.13 s | 5.35 s | 50.33 s |
| Arrow stock sink | 12.18 s | 6.64 s | 6.39 s | 36.86 s |

The Arrow stock callback spent 4.88 s P95 collecting Spark results and 1.61 s P95 writing Delta. The trigger still includes source-offset, state and checkpoint work. Both profiles finished the short comparison with zero sampled Kafka lag on both topics. In its final 150-second window, Arrow processed 74,322 input rows and committed 74,322 stock-ledger rows, including control records.

### Browser and Gold replay

Private Chromium measured each search from Enter. RELIANCE was the default symbol and was already selected when timing began. No chart disappearance or page error was sampled.

| Browser case | First new producer preview | First new processed quote | Eligible verified headline | Preview gap P50 / P95 |
|---|---:|---:|---:|---:|
| RELIANCE, already selected | 2.64 s | 29.22 s | Already visible | 1.45 / 2.50 s |
| BRITANNIA, uncached | 8.66 s | 29.56 s | None observed | 1.21 / 2.03 s |
| ITC, selected by search | 8.49 s | 22.91 s | 7.09 s, previously verified | 1.25 / 1.61 s |

RELIANCE and BRITANNIA PostgreSQL quotes matched exact Silver event IDs and prices. The cold processed-price target was missed. ITC measured retrieval of an available verified classification. No browser sample established the time to discover and classify a new external article.

The isolated accelerated replay ran with both Arrow writers and actual ProsusAI FinBERT. The article became query-eligible in PostgreSQL 0.207 s after verification, and a separate provisional SQL sample returned in 3.62 ms. The replay asserted stock movement without news, provisional sentiment before finalization, and no look-ahead. After advancing both replay clocks, five matched five-minute windows at one-minute slides reached Gold Delta in 19.49 s wall time and PostgreSQL in 20.58 s. Each contained ten ticks and one four-minute-late article. Restart and duplicate replay preserved those counts. The fixture kept the ten-minute watermark and used an accelerated event clock.

Under full load, 120 live provisional SQL reads for RELIANCE took 62 ms median and 107 ms P95. The newest processed bar in those reads was 35.11 s old at median and 44.57 s at P95. Each read contained processed ticks. None had eligible in-window news, so the sustained simulation did not establish a live eligible-news-to-correlation latency.

### Warmed 30-minute acceptance run

The selected four-core Arrow profile ran continuously from 19:05:10 to 19:35:10 IST. The 61 interval samples retained processed prices for 50/50 Nifty equities. Rates below divide rows from fully observed batches by 1,800 seconds, so stage counts have different commit boundaries.

| Stage | Nonempty batches | P50 | P95 | P99 | Max | ≥2 s | Input/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Bronze stock full trigger | 267 | 6.23 s | 11.79 s | 15.03 s | 20.15 s | 267 | 527.38 |
| Silver stock full trigger | 218 | 7.66 s | 11.50 s | 13.97 s | 14.91 s | 218 | 530.30 |
| Silver news full trigger | 195 | 4.24 s | 6.33 s | 7.99 s | 8.80 s | 195 | 5.71 |
| Silver stock Arrow callback | 218 | 3.14 s | 5.57 s | 6.31 s | 7.37 s | 202 | — |
| Silver news callback | 196 | 1.05 s | 1.88 s | 2.37 s | 3.23 s | 8 | 5.71 |
| Committed-Silver quote projection | 218 | 0.51 s | 1.12 s | 1.84 s | 2.49 s | 1 | — |

Newest processed Nifty price age was 20.65 / 31.27 / 41.84 / 44.40 s at P50/P95/P99/max. All 50 prices were under 30 seconds old in 54 of 61 samples. The clock generated 529.71 ticks/s across Nifty and leased equities at the 100 ms nominal cadence. Its P95 of per-batch P95 scheduling delay was 144 ms, with a 783 ms maximum. Finalized stock-only windows reached PostgreSQL 673.50 s after window end at P95, inclusive of watermark progression. The isolated replay above established the actual joined result.

Stock Kafka lag was zero at each sample. News lag peaked at 1,700 and ended at zero. The largest sampled Bronze-to-Silver commit gaps were three stock versions and one news version. Ready or verified-but-unprocessed publisher work was zero in each sampled point. The cumulative terminal Google News links without a public publisher target rose from 643 to 654. The cumulative retry count rose from 35 to 36. Those terminal links stayed outside verified news.

Host CPU was 99.8% median and 100% peak. Spark used 2.58 cores in a 30-second process sample. Host RAM used was 8.71 GiB median and 8.93 GiB peak. Filesystem usage grew from 21.83 to 22.60 GiB. The P95 Arrow commit itself was 1.59 s. Spark collection, the Bronze write and trigger overhead remain material on this fixed host. The observed full-trigger and processed freshness targets remain open.

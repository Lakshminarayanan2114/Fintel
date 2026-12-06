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

The same-duration comparison ran 15:17:52–15:23:52 IST with browser traffic and retained checkpoints. RSS arrivals differed between the two intervals. The runtime settings and code changes were deployed together, so this full-pipeline comparison measures the combined effect.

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

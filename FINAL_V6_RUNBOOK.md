# FinTel V6 — final optimization candidate and local runbook

**Status:** source candidate, not a certified release. Existing hybrid integration was reported passing, but full-load Silver triggers remained over 2 seconds. The final profile requires a fresh regression and measured benchmark. No SLA claim is made.

## Existing Codespace (preserve state)

Stop the running supervisor with Ctrl+C in its terminal, wait for its child processes to exit, then:

```bash
cd /workspaces/Fintel
git status --short
git pull --ff-only origin fintel-v6-codespace
source .venv-v6/bin/activate
python -m pip install 'psycopg-pool>=3.2,<4'
python -m compileall -q fintel_v6 scripts
python -m pytest -q tests_v6
LIVE_TICK=false python -m fintel_v6.hybrid_preflight
```

If git reports local conflicts, or tests/preflight fail, stop and preserve the logs; do not reset the branch or delete checkpoints. Keep the original shuffle partition count. Once Python Bronze/serving cursors exist, stay in hybrid mode on that dataset.

Start the final candidate:
```bash
V6_RUN_MODE=sim HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false bash scripts/run-v6-final.sh
```
Use offline mode only when model files are already cached.

From a second terminal:
```bash
source .venv-v6/bin/activate
LIVE_TICK=false python scripts/benchmark-v6.py --seconds 180 --interval 15 --require-sla | tee ~/fintel-logs/v6-final-benchmark.jsonl
```
Allow the benchmark to complete; use a warmed 1800-second run for sustained evidence. All nonempty Silver full triggers and measured record ages must be below 2 seconds; the strict benchmark also checks real uncached inference, canonical articles, throughput, freshness and run health. A nonzero exit is not a pass. Use `set -o pipefail` when piping to tee.

## New local machine (Linux or Windows WSL2 Ubuntu)

Prerequisites: Python 3.11, Java 17, Docker with Compose v2, network access for dependencies/models/market providers, enough disk/RAM. Recommended initial profile: at least 4 logical CPUs, 16 GB RAM, ample disk. Native Windows hybrid is not validated; use WSL2 with Docker Desktop WSL integration and extract the archive into the Linux home directory.

Extract the GitHub source ZIP and open its root folder in a Linux/WSL terminal. Ensure no other Kafka/PostgreSQL/Streamlit services occupy ports 9092, 5432, 8501. Then:
```bash
python3 --version
java -version
docker compose version
bash scripts/setup-v6.sh
source .venv-v6/bin/activate
```
If your default python3 is not Python 3.11, install/configure 3.11 first. Alternatively create the venv manually:
```bash
python3.11 -m venv .venv-v6
source .venv-v6/bin/activate
python -m pip install --upgrade pip
python -m pip install torch --index-url https://download.pytorch.org/whl/cpu
python -m pip install -r fintel_v6/requirements.txt
cp -n .env.v6.example .env.v6
python -m pytest -q tests_v6
```
Edit .env.v6 locally: set a strong PostgreSQL password and the matching DATABASE_URL (URL-encode special characters in the URL); configure your own provider credentials and NSE holiday dates. Never commit secrets. Fresh data may use SPARK_SHUFFLE_PARTITIONS=4; do not change that value on existing checkpoints.

```bash
V6_RUN_MODE=sim bash scripts/run-v6-final.sh
```
First launch needs internet for Maven and Hugging Face unless dependencies/models are already cached. Open http://localhost:8501 (or private forwarded port 8501). The ZIP contains source, not venv, model weights, data or local secrets. Existing Compose services and volumes are preserved; do not run down -v.

## Presentation mode

```bash
V6_RUN_MODE=auto bash scripts/run-v6-final.sh
```
Auto uses the configured NSE calendar and IST time at startup. Live and simulation have separate topics, schemas and data directories. Use sim to force Brownian simulation; use live to require the configured market session (refuses startup if closed). Stop the supervisor before changing modes. The display must distinguish simulated prices, actual provider observations, provisional correlation and finalized Gold.

## Validation

With the pipeline stopped and isolated fixture infrastructure running on loopback:
```bash
V6_HYBRID=true V6_SCHEDULER_POOLS=true V6_DB_POOL=true V6_DELTA_RS_STOCK=true V6_DELTA_RS_NEWS=true HF_HUB_OFFLINE=1 SEMANTIC_ENABLED=false SPARK_MASTER='local[4]' NLP_CPU_THREADS=1 python scripts/replay-v6-fixture.py --abrupt-restart --negative-correlation --model-workload
```
Use offline mode only with cached models. Fixture creates unique topics, database and temporary data. Negative correlation uses explicitly synthetic declining test prices and real FinBERT classification, not proof of market causality. Abrupt restart kills only the isolated engine group. Existing production data must never be used for destructive tests. Broker outage, database outage, full dynamic-symbol workload, live-market performance and browser latency still need controlled validation.

## Decisions and limitations

- Six Spark streaming queries remain: accepted/rejected stock, news and three Gold queries. Separate rejected processing is retained to protect stateful checkpoint semantics.
- FAIR scheduling and less frequent background Gold/rejection triggers reduce CPU contention but may increase background projection/rejection delay. Event-time windows and watermarks are unchanged.
- FinBERT LRU caches exact model inputs; durable news identity/decision storage remains authoritative. Cache hits are not counted as actual inference.
- Connection pooling and one-read stock projection reduce redundant work without bypassing committed Silver.
- No record suppression, artificial sentiment, watermark shortening or data resets.
- The profile is an experiment. If it cannot meet the strict target at full workload, retain honest metrics and revisit architecture or resources rather than presenting an unverified SLA.

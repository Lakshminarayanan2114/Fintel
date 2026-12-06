"""Sample a running V6 simulation and summarize its nonempty ETL triggers."""
import argparse
import json
import sys
import sqlite3
from contextlib import closing
import time
from pathlib import Path

import psutil

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fintel_v6.common.db import query
from fintel_v6.common.settings import DATA, IST, MODE, now

FRESHNESS = """
SELECT count(*) AS registered, count(m.event_time) AS with_price,
       count(*) FILTER (WHERE m.event_time >= now()-interval '30 seconds') AS fresh,
       count(*) FILTER (WHERE m.event_time >= now()-interval '2 seconds') AS fresh_under_2s,
       percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM now()-m.event_time)) AS symbol_price_age_p95_s,
       extract(epoch FROM now()-max(m.event_time)) AS newest_age_s,
       extract(epoch FROM now()-min(m.event_time)) AS oldest_age_s
FROM securities s LEFT JOIN latest_market m USING(symbol)
WHERE s.nifty50 AND s.listed
"""
BACKLOG = """
SELECT DISTINCT ON (stage) stage, completed_at, (details->>'kafka_backlog')::bigint AS lag
FROM batch_audit WHERE run_id=%s AND details->>'kafka_backlog' IS NOT NULL
ORDER BY stage, audit_id DESC
"""
SUMMARY = """
SELECT stage, status, count(*) AS batches, sum(input_count) AS inputs,
       sum(output_count) AS outputs,
       sum(input_count)/%s AS inputs_per_second,
       percentile_cont(.50) WITHIN GROUP (ORDER BY duration_ms) AS p50_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY duration_ms) AS p95_ms,
       percentile_cont(.99) WITHIN GROUP (ORDER BY duration_ms) AS p99_ms,
       max(duration_ms) AS max_ms, count(*) FILTER (WHERE duration_ms >= 2000) AS over_2s,
       sum((details->>'canonical')::bigint) AS canonical_news,
       count(*) FILTER (WHERE CASE WHEN details ? 'finbert_inferred' THEN (details->>'finbert_inferred')::bigint > 0 ELSE (details->>'finbert_ms')::double precision > 0 END) AS real_finbert_batches,
       sum((details->>'finbert_inferred')::bigint) AS finbert_inferred,
       sum((details->>'finbert_cache_hits')::bigint) AS finbert_cache_hits,
       max((details->>'bronze_to_silver_max_ms')::double precision) AS bronze_to_silver_max_ms,
       sum((details->>'bronze_to_silver_over_2s')::bigint) AS bronze_to_silver_over_2s,
       sum((details->>'bronze_to_silver_records')::bigint) AS bronze_to_silver_records,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'bronze_to_silver_batch_p95_ms')::double precision) AS record_batch_p95_of_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'collect_ms')::double precision) AS collect_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'resolve_ms')::double precision) AS resolve_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'delta_write_ms')::double precision) AS write_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details#>>'{spark_phases_ms,addBatch}')::double precision) AS spark_add_batch_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'trigger_start_gap_ms')::double precision) AS start_gap_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'postgres_ms')::double precision) AS postgres_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'queue_age_ms')::double precision) AS verification_age_p95_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'schedule_p95_ms')::double precision) AS tick_schedule_p95_of_p95_ms,
       max((details->>'schedule_max_ms')::double precision) AS tick_schedule_max_ms,
       percentile_cont(.95) WITHIN GROUP (ORDER BY (details->>'end_to_projection_ms')::double precision) AS gold_projection_p95_ms
FROM batch_audit
WHERE run_id=%s AND started_at >= %s AND completed_at <= %s
  AND (status <> 'SUCCESS' OR input_count > 0 OR output_count > 0)
GROUP BY stage,status ORDER BY stage,status
"""


def emit(**data):
    print(json.dumps(data, default=str), flush=True)


def pressure():
    metrics = {}
    for resource in ('cpu', 'io', 'memory'):
        path = Path('/proc/pressure') / resource
        if path.exists():
            metrics[resource] = path.read_text().splitlines()
    return metrics


def silver_source_positions():
    positions = {}
    for kind in ('stock', 'news'):
        delta = DATA / 'bronze' / kind / '_delta_log'
        commits = DATA / 'checkpoints' / f'silver_{kind}' / 'commits'
        offsets = commits.parent / 'offsets'
        latest = max((int(p.stem) for p in delta.glob('*.json') if p.stem.isdigit()), default=None)
        committed = max((int(p.name) for p in commits.glob('*') if p.name.isdigit()), default=None)
        if committed is not None:
            # Delta offsets may address a position inside a version or the start of its successor.
            offset = json.loads((offsets / str(committed)).read_text().splitlines()[2])
            if 'reservoirVersion' in offset:
                positions[kind] = dict(bronze_version=latest, silver_version=offset['reservoirVersion'],
                                       silver_file_index=offset['index'])
            else:
                state = DATA / 'checkpoints' / ('committed_files_' + kind) / 'state.json'
                published = json.loads(state.read_text())['next_version'] if state.exists() else None
                positions[kind] = dict(bronze_version=latest, published_next_version=published,
                                       silver_file_source_offset=offset)
    return positions


def verification_stats():
    path=DATA/'news-outbox.sqlite'
    if not path.exists():
        return None
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='verification_jobs'").fetchone():
            return None
        states=dict(conn.execute('SELECT state,count(*) FROM verification_jobs GROUP BY state'))
        oldest,retries=conn.execute("""SELECT min(queued) FILTER (WHERE state IN ('READY','VERIFIED')),
            coalesce(sum(max(attempts-1,0)),0) FROM verification_jobs""").fetchone()
        reasons=dict(conn.execute("""SELECT error,count(*) FROM verification_jobs WHERE state='TERMINAL'
            GROUP BY error ORDER BY count(*) DESC LIMIT 12"""))
        return dict(states=states,oldest_pending_s=max(0,time.time()-oldest) if oldest else None,
                    retries=retries,terminal_reasons=reasons)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=int, default=1800)
    parser.add_argument('--interval', type=int, default=30)
    parser.add_argument('--require-sla', action='store_true', help='Exit nonzero unless observed full triggers and commit ages meet the strict two-second target')
    args = parser.parse_args()
    if MODE != 'sim' or min(args.seconds, args.interval) <= 0:
        parser.error('Use simulation mode and positive durations')
    [run] = query('SELECT run_id,status FROM pipeline_runs ORDER BY started_at DESC LIMIT 1')
    if run['status'] != 'RUNNING':
        raise SystemExit(f"The latest simulation is {run['status']}")
    run_id = run['run_id']
    started_at = now()
    start = time.monotonic()
    next_sample = start
    psutil.cpu_percent()
    freshness_samples = []
    while True:
        sampled_at = now()
        elapsed = time.monotonic() - start
        [status] = query('SELECT status FROM pipeline_runs WHERE run_id=%s', (run_id,))
        disk_io = psutil.disk_io_counters()
        freshness = query(FRESHNESS)[0]
        freshness_samples.append(freshness)
        emit(sample_at=sampled_at.astimezone(IST), elapsed_s=round(elapsed, 2), run_id=run_id,
             status=status['status'], nifty=freshness, backlog=query(BACKLOG, (run_id,)),
             cpu_pct=psutil.cpu_percent(), memory_bytes=psutil.virtual_memory().used,
             disk_used_bytes=psutil.disk_usage(DATA).used,
             disk_io=disk_io._asdict() if disk_io else None, pressure=pressure(),
             delta_positions=silver_source_positions(), verification=verification_stats())
        if elapsed >= args.seconds or status['status'] != 'RUNNING':
            break
        next_sample = min(next_sample + args.interval, start + args.seconds)
        time.sleep(max(0, next_sample - time.monotonic()))
    stages = query(SUMMARY, (max(elapsed, .001), run_id, started_at, sampled_at))
    successful = {row['stage']:row for row in stages if row['status']=='SUCCESS'}
    stock = successful.get('silver_stock', {})
    news = successful.get('silver_news_trigger', {})
    stock_commit = successful.get('silver_stock_arrow', {})
    news_commit = successful.get('silver_news', {})
    def trigger_ok(row):
        return row.get('batches',0)>=10 and row.get('over_2s')==0
    def age_ok(row):
        return (row.get('bronze_to_silver_records') or 0)>0 and row.get('bronze_to_silver_over_2s')==0
    gates = dict(
        stock_triggers_under_2s=trigger_ok(stock),
        news_triggers_under_2s=trigger_ok(news),
        stock_commit_age_under_2s=age_ok(stock_commit),
        news_commit_age_under_2s=age_ok(news_commit),
        actual_canonical_news_observed=(news_commit.get('canonical_news') or 0)>0,
        actual_silver_finbert_observed=(news_commit.get('real_finbert_batches') or 0)>0,
        stock_throughput_500_per_second=(stock.get('inputs_per_second') or 0)>=500,
        nifty_50_processed_under_2s=all(x['registered']==50 and x['fresh_under_2s']==50 for x in freshness_samples),
        no_failed_silver_batches=not any(r['stage'].startswith('silver_') and r['status']=='FAILED' for r in stages),
        run_remained_running=status['status']=='RUNNING')
    emit(run_id=run_id, start_at=started_at.astimezone(IST), end_at=sampled_at.astimezone(IST),
         elapsed_s=round(elapsed, 2), stages=stages, observed_sla_gates=gates,
         observed_sla_pass=all(gates.values()),
         note='Observed gates only; canonical articles can reuse priority decisions. Full acceptance still requires actual inference, reconciliation, lag, replay and browser tests.')
    return int(status['status'] != 'RUNNING' or (args.require_sla and not all(gates.values())))


if __name__ == '__main__':
    sys.exit(main())

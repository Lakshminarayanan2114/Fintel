"""Read-only end-to-end acceptance report. No manufactured success or data reset."""
from .common.db import query
from .common.settings import now,MODE
import sys

def main():
    runs=query("SELECT run_id,status,started_at,completed_at FROM pipeline_runs ORDER BY started_at DESC LIMIT 1")
    if not runs:
        print("NO RUN"); return 1
    r=runs[0]; run=r['run_id']; print('RUN',run,MODE,r['status'],r['started_at'])
    stages=query("""SELECT stage,count(*) AS batches,sum(input_count) AS inputs,
        sum(output_count) AS outputs,round(avg(duration_ms)::numeric,1) AS mean_ms,
        round(percentile_cont(.95) WITHIN GROUP (ORDER BY duration_ms)::numeric,1) AS p95_ms,
        round(max(duration_ms)::numeric,1) AS max_ms,count(*) FILTER(WHERE duration_ms>=2000) AS over_2s
        FROM batch_audit WHERE run_id=%s AND status='SUCCESS' GROUP BY stage ORDER BY stage""",(run,))
    for s in stages: print(dict(s))
    print('=== PERSISTED OUTPUT ===')
    for table in ('preview_market_samples','preview_news','latest_market','market_bars','news','gold_stock','gold_join','alerts'):
        print(table,query('SELECT count(*) AS total FROM '+table)[0]['total'])
    freshness=query("""SELECT count(*) FILTER(WHERE event_time>=now()-interval '30 seconds') AS fresh,
        max(event_time) AS latest FROM latest_market""")[0]
    print('PROCESSED FRESHNESS',freshness)
    print('NIFTY 50',query("""SELECT count(*) AS expected,
        count(*) FILTER(WHERE m.event_time>=now()-interval '30 seconds') AS processed_fresh,
        count(*) FILTER(WHERE p.event_time>=now()-interval '30 seconds') AS producer_fresh
        FROM securities s LEFT JOIN latest_market m USING(symbol)
        LEFT JOIN LATERAL(SELECT event_time FROM preview_market_samples WHERE symbol=s.symbol ORDER BY sample_at DESC LIMIT 1)p ON true
        WHERE s.nifty50 AND s.listed""")[0])
    print('NEWS SENTIMENT',query("""SELECT sentiment,count(*) AS total,count(*) FILTER(WHERE url IS NOT NULL AND url<>'') AS with_links
        FROM news GROUP BY sentiment ORDER BY sentiment"""))
    print('GOLD FRESHNESS',query("""SELECT (SELECT max(window_end) FROM gold_stock) AS stock_latest,
        (SELECT max(window_end) FROM gold_join) AS join_latest""")[0])
    # Evaluate nonempty Silver trigger batches only; no-input microbatches are not evidence of SLA.
    silver=query("""SELECT stage,count(*) AS n,round(percentile_cont(.95) WITHIN GROUP(ORDER BY duration_ms)::numeric,1) AS p95_ms,
        count(*) FILTER(WHERE duration_ms>=2000) AS violations FROM batch_audit
        WHERE run_id=%s AND status='SUCCESS' AND input_count>0
        AND stage IN ('silver_stock','silver_news','silver_news_trigger')
        GROUP BY stage""",(run,))
    for s in silver: print('SILVER SLA',dict(s))
    passed=len(silver)==3 and all(x['violations']==0 and x['n']>=10 for x in silver)
    print('SILVER SLA:', 'PASS (observed batches)' if passed else 'NOT ESTABLISHED / FAIL')
    lag=query("""SELECT DISTINCT ON (stage) stage,(details->>'kafka_backlog')::bigint AS records,completed_at
        FROM batch_audit WHERE run_id=%s AND details->>'kafka_backlog' IS NOT NULL
        ORDER BY stage,audit_id DESC""",(run,))
    print('KAFKA BACKLOG',lag or 'unavailable')
    rate=query("""SELECT sum(input_count)*1000/nullif(sum(duration_ms),0) AS ticks_per_second
        FROM batch_audit WHERE run_id=%s AND stage='producer_stock' AND status='SUCCESS'""",(run,))[0]
    print('KAFKA PRODUCER ACKNOWLEDGMENTS PER SECOND',rate['ticks_per_second'])
    print('Note: search-to-browser latency and matched late-news windows require controlled end-to-end tests.')
    return 0 if passed else 1
if __name__=='__main__': sys.exit(main())

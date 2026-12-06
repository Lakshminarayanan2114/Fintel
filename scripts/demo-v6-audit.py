"""Print actual current-run audit evidence, in seconds and IST."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from fintel_v6.common.db import query
from fintel_v6.common.settings import IST

def main():
    runs=query('SELECT run_id,mode,status,started_at FROM pipeline_runs ORDER BY started_at DESC LIMIT 1')
    if not runs:
        print('No pipeline run found in selected database/mode'); return
    r=runs[0]
    print('Run:',r['run_id'],'Mode:',r['mode'],'Status:',r['status'])
    print('Started:',r['started_at'].astimezone(IST).strftime('%Y-%m-%d %H:%M:%S IST'))
    rows=query("""SELECT stage,count(*) AS batches,sum(input_count) AS inputs,
        percentile_cont(.5) WITHIN GROUP(ORDER BY duration_ms)/1000 AS median_s,
        percentile_cont(.95) WITHIN GROUP(ORDER BY duration_ms)/1000 AS p95_s,
        max(duration_ms)/1000 AS max_s,
        count(*) FILTER(WHERE duration_ms>=2000) AS over_2s,
        count(*) FILTER(WHERE status='FAILED') AS failed
        FROM batch_audit WHERE run_id=%s AND
        (coalesce(input_count,0)>0 OR coalesce(output_count,0)>0 OR status='FAILED')
        GROUP BY stage ORDER BY stage""",(r['run_id'],))
    print(f"{'STAGE':28} {'BATCHES':>8} {'INPUTS':>12} {'P50(s)':>8} {'P95(s)':>8} {'MAX(s)':>8} {'>=2s':>6} {'FAIL':>6}")
    for x in rows:
        print(f"{x['stage']:28} {x['batches']:8} {str(x['inputs'] or 0):>12} {x['median_s']:8.3f} {x['p95_s']:8.3f} {x['max_s']:8.3f} {x['over_2s']:6} {x['failed']:6}")
    print('Silver SLA: full trigger stages silver_stock / silver_news_trigger; callback times are separate.')
    print('Producer rows are reporting intervals, not per-record processing times.')
    print('Gold trigger execution is distinct from event-time finalization (10-minute watermark).')
    print('Latest completed attempts:')
    for x in query("""SELECT DISTINCT ON(stage) stage,batch_id,status,completed_at,duration_ms
        FROM batch_audit WHERE run_id=%s ORDER BY stage,audit_id DESC""",(r['run_id'],)):
        print(f"{x['stage']:28} batch={x['batch_id']} {x['status']} {x['duration_ms']/1000:.3f}s {x['completed_at'].astimezone(IST).strftime('%d %b %H:%M:%S IST')}")
if __name__=='__main__': main()

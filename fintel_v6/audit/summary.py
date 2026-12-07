"""Current-run performance summaries and bounded rotating batch logs."""
import argparse
import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path
from logging.handlers import RotatingFileHandler
from ..common.settings import IST, now
from ..common.db import query

STAGES = (
    'provider_stock','provider_news','producer_stock','producer_news','tick_clock',
    'bronze_stock','bronze_news','silver_stock','silver_stock_arrow',
    'silver_stock_rejected','silver_news','silver_news_trigger','priority_news',
    'gold_stock','gold_news','gold_join','serving_stock','serving_news',
    'serving_gold_stock','serving_gold_join','serving_stock_recent','dynamic_search',
)
# Producer audit durations are reporting intervals, not per-event latency.
THRESHOLDS = {'silver_stock':2.,'silver_news_trigger':2.,
    'gold_stock':5.,'gold_news':5.,'gold_join':5.,
    'bronze_stock':2.,'bronze_news':2.,'serving_stock':2.,'serving_news':2.,
    'serving_gold_stock':2.,'serving_gold_join':2.,'serving_stock_recent':2.,'dynamic_search':10.}
LOG_DIR=Path(os.getenv('FINTEL_LOG_DIR',str(Path.home()/'fintel-logs')))
def logger(name):
    log=logging.getLogger('fintel.refined.'+name)
    if not log.handlers:
        LOG_DIR.mkdir(parents=True,exist_ok=True)
        handler=RotatingFileHandler(LOG_DIR/name,maxBytes=8*1024*1024,backupCount=2,encoding='utf-8')
        handler.setFormatter(logging.Formatter('%(message)s'))
        log.addHandler(handler);log.setLevel(logging.INFO);log.propagate=False
    return log

def ist(value):
    if isinstance(value,str): value=datetime.fromisoformat(value.replace('Z','+00:00'))
    return value.astimezone(IST).isoformat(timespec='milliseconds') if value else None

def write_batch(d):
    """Called by the single audit spool drainer, not by Spark callbacks."""
    seconds=d['duration_ms']/1000
    stage=d['stage']; threshold=THRESHOLDS.get(stage)
    failed=d['status'] in ('FAILED','SLA_MISSED')
    measured=d['status']=='SUCCESS' and (d.get('input_count') or 0)>0
    # No-data triggers and callback-only timing are recorded but not counted as full SLA samples.
    breach=measured and threshold is not None and seconds>=threshold
    payload={**d,'started_at_ist':ist(d['started_at']),'completed_at_ist':ist(d['completed_at']),
             'duration_s':round(seconds,3),'threshold_s':threshold,
             'threshold_met':not breach if measured and threshold is not None else None}
    logger('LAYER_PERFORMANCE.log').info(json.dumps(payload,default=str))
    if breach or failed:
        logger('SLOW_BATCHES.log').info(json.dumps({**payload,'excess_s':round(max(0,seconds-threshold),3) if threshold is not None else None},default=str))

def summarize(run_id,minutes=None):
    rows=query("""SELECT stage,count(*) AS batches,sum(input_count) AS inputs,sum(output_count) AS outputs,
        round(min(duration_ms)::numeric/1000,3) AS min_s,
        round(avg(duration_ms)::numeric/1000,3) AS avg_s,
        round((percentile_cont(.50) WITHIN GROUP(ORDER BY duration_ms))::numeric/1000,3) AS p50_s,
        round((percentile_cont(.95) WITHIN GROUP(ORDER BY duration_ms))::numeric/1000,3) AS p95_s,
        round((percentile_cont(.99) WITHIN GROUP(ORDER BY duration_ms))::numeric/1000,3) AS p99_s,
        round(max(duration_ms)::numeric/1000,3) AS max_s,
        count(*) FILTER(WHERE status='FAILED') AS failures,
        count(*) FILTER(WHERE status='SUCCESS' AND input_count>0) AS measured,
        count(*) FILTER(WHERE status='SUCCESS' AND input_count>0 AND duration_ms>=2000) AS over_2s,
        count(*) FILTER(WHERE status='SUCCESS' AND input_count>0 AND duration_ms>=5000) AS over_5s,
        count(*) FILTER(WHERE status='SUCCESS' AND input_count>0 AND duration_ms>=10000) AS over_10s,
        max(completed_at) AS latest_completed_at
        FROM batch_audit WHERE run_id=%s AND (%s::int IS NULL OR completed_at>=now()-(%s::int*interval '1 minute'))
        GROUP BY stage""",(run_id,minutes,minutes))
    found={r['stage']:r for r in rows}
    result=[]
    for stage in dict.fromkeys((*STAGES,*sorted(found))):
        r=found.get(stage)
        if r is None:
            result.append(dict(stage=stage,status='NO BATCH RECORDED',batches=0));continue
        r=dict(r);threshold=THRESHOLDS.get(stage)
        measured=r['measured'];slow=r.get({2.:'over_2s',5.:'over_5s',10.:'over_10s'}.get(threshold,'')) if threshold else None
        r['slow_batches']=slow;r['threshold_s']=threshold
        r['sla_pct']=round(100*(measured-slow)/measured,2) if slow is not None and measured else None
        r['status']='FAILURES' if r['failures'] else 'RECORDED'
        r['latest_completed_at']=ist(r['latest_completed_at'])
        for k in ('over_2s','over_5s','over_10s'):r.pop(k,None)
        result.append(r)
    return result

def current_run():
    rows=query("SELECT run_id,status,started_at FROM pipeline_runs ORDER BY started_at DESC LIMIT 1")
    return rows[0] if rows else None

def snapshot(run_id=None):
    rows=query('SELECT run_id,status,started_at,completed_at FROM pipeline_runs WHERE run_id=%s',(run_id,)) if run_id else []
    run=(rows[0] if rows else {'run_id':run_id}) if run_id else current_run()
    if not run:return {'status':'NO RUN'}
    rid=run['run_id']
    fresh=query("""SELECT count(*) AS symbols,max(event_time) AS latest_observation,
        round(avg(extract(epoch FROM now()-event_time))::numeric,3) AS avg_age_s,
        round(max(extract(epoch FROM now()-event_time))::numeric,3) AS max_age_s,
        count(*) FILTER(WHERE event_time>=now()-interval '2 seconds') AS fresh_2s
        FROM latest_market""")[0]
    news=query("""SELECT (SELECT count(*) FROM news) AS news_rows,
        (SELECT count(*) FROM classified_news WHERE silver_projected_at IS NOT NULL) AS visible_news,
        (SELECT count(*) FROM gold_stock) AS stock_windows,
        (SELECT count(*) FROM gold_join) AS integrated_windows""")[0]
    return dict(run=run,summary_at_ist=ist(now()),freshness=fresh,table_counts=news,
        rolling_5m=summarize(rid,5),current_run=summarize(rid))

def emit(run_id=None,save=True):
    report=snapshot(run_id)
    if save:logger('PERFORMANCE_SUMMARY.log').info(json.dumps(report,default=str))
    return report

def monitor(stop,run_id):
    while not stop.wait(30):
        try:emit(run_id)
        except Exception:logging.getLogger(__name__).exception('Performance summary unavailable')

def main():
    p=argparse.ArgumentParser();p.add_argument('--follow',action='store_true');p.add_argument('--interval',type=int,default=10);a=p.parse_args()
    while True:
        report=emit(save=False)
        print('\nFINTEL current run · '+str(report.get('summary_at_ist','')),flush=True)
        print('Freshness:',report.get('freshness'),flush=True)
        print('Tables:',report.get('table_counts'),flush=True)
        import pandas as pd
        print(pd.DataFrame(report.get('current_run',[])).to_string(index=False),flush=True)
        if not a.follow:return
        time.sleep(max(5,a.interval))
if __name__=='__main__':main()

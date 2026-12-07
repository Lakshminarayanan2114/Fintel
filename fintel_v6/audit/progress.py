import json,time,logging
from datetime import datetime,timezone,timedelta
from pyspark.sql.streaming import StreamingQueryListener
from .log import record
from ..common.settings import IST
LOG=logging.getLogger(__name__)

def kafka_backlog(sources):
    lag=[]
    for source in sources:
        if not source.get('description','').startswith('Kafka'):
            continue
        end=source.get('endOffset')
        latest=source.get('latestOffset')
        end=json.loads(end) if isinstance(end,str) else end
        latest=json.loads(latest) if isinstance(latest,str) else latest
        if not end or not latest:
            continue
        lag.extend(max(0,value-end[topic][partition])
                   for topic,partitions in latest.items()
                   for partition,value in partitions.items()
                   if partition in end.get(topic,{}))
    return sum(lag) if lag else None

class Progress(StreamingQueryListener):
    def __init__(self):
        self.previous_start = {}
    def onQueryStarted(self,event):
        LOG.info('QUERY START %s %s',event.name,event.id)
    def onQueryIdle(self,event): pass
    def onQueryTerminated(self,event):
        LOG.info('QUERY END %s exception=%s',event.id,event.exception)
    def onQueryProgress(self,event):
        try:
            p=json.loads(event.progress.json)
            name=p.get('name') or 'stream'
            # foreachBatch stages already emit durable commit/failure audit.
            if name.startswith('serving_') and name != 'serving_stock': return
            if name=='serving_stock': name='serving_stock_trigger'
            start=datetime.fromisoformat(p['timestamp'].replace('Z','+00:00'))
            prior=self.previous_start.get(p['id'])
            self.previous_start[p['id']]=start
            count=p.get('numInputRows',0); dur=p.get('durationMs',{}).get('triggerExecution',0)
            if not count and not p.get('stateOperators'): return
            if name=='silver_news':
                name='silver_news_trigger'
            state=p.get('stateOperators',[])
            sink=p.get('sink',{}).get('numOutputRows')
            dropped=sum(x.get('numRowsDroppedByWatermark',0) for x in state)
            duplicate=sum(x.get('customMetrics',{}).get('numDroppedDuplicateRows',0) for x in state)
            record(name,p['id'],p['batchId'],start,time.perf_counter()-dur/1000,
                completion_time=start+timedelta(milliseconds=dur),duration_override_ms=dur,
                input_count=count,output_count=sink if sink is not None and sink>=0 else None,
                exact_duplicates=duplicate,watermark_dropped=dropped,watermark=(datetime.fromisoformat(p['eventTime']['watermark'].replace('Z','+00:00')).astimezone(IST).strftime('%Y-%m-%d %H:%M:%S IST') if p.get('eventTime',{}).get('watermark') else None),
                input_rate=p.get('inputRowsPerSecond'),process_rate=p.get('processedRowsPerSecond'),
                kafka_backlog=kafka_backlog(p.get('sources',[])),
                state_rows=sum(x.get('numRowsTotal',0) for x in state),spark_duration_ms=dur,
                spark_phases_ms=p.get('durationMs',{}),
                trigger_start_gap_ms=(start-prior).total_seconds()*1000 if prior else None,
                within_spec=dur<2000 if name in ('silver_stock','silver_news_trigger') else None)
        except Exception:
            LOG.exception('Could not record Spark progress')

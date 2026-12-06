import json,time,logging
from datetime import datetime,timezone
from pyspark.sql.streaming import StreamingQueryListener
from .log import record
from ..common.settings import DATA
LOG=logging.getLogger(__name__)
class Progress(StreamingQueryListener):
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
            if name.startswith('serving_'): return
            count=p.get('numInputRows',0); dur=p.get('durationMs',{}).get('triggerExecution',0)
            if not count and not p.get('stateOperators'): return
            if name=='silver_news':
                name='silver_news_trigger'
                if count and dur>=2000:
                    latch=DATA/'semantic-disabled.txt'
                    if not latch.exists(): latch.write_text('Spark full trigger exceeded 2000ms: '+str(dur))
            state=p.get('stateOperators',[])
            sink=p.get('sink',{}).get('numOutputRows')
            dropped=sum(x.get('numRowsDroppedByWatermark',0) for x in state)
            duplicate=sum(x.get('customMetrics',{}).get('numDroppedDuplicateRows',0) for x in state)
            start=datetime.fromisoformat(p['timestamp'].replace('Z','+00:00'))
            record(name,p['id'],p['batchId'],start,time.perf_counter()-dur/1000,
                input_count=count,output_count=sink if sink is not None and sink>=0 else None,
                exact_duplicates=duplicate,watermark_dropped=dropped,watermark=p.get('eventTime',{}).get('watermark'),
                input_rate=p.get('inputRowsPerSecond'),process_rate=p.get('processedRowsPerSecond'),
                state_rows=sum(x.get('numRowsTotal',0) for x in state),spark_duration_ms=dur,
                within_spec=dur<2000 if name in ('silver_stock','silver_news_trigger') else None)
        except Exception:
            LOG.exception('Could not record Spark progress')

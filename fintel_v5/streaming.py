"""Kafka -> native Delta Bronze -> committed Delta Silver -> transactional Gold.
No watermark-based discards: late/backfill rows recompute affected stock windows.
"""
import argparse
import json
import logging
import os
import signal
import threading
import uuid
from pathlib import Path
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F, types as T
from .settings import DATA, BROKER, STOCK_TOPIC, NEWS_TOPIC, now, log_setup
from .validation import validate
from .storage import already_committed, commit_batch
from .models import Models
from .health import heartbeat, lag_from_progress

LOG=logging.getLogger(__name__)
STOP=threading.Event()
BRONZE_SCHEMA=T.StructType([T.StructField('topic',T.StringType()),T.StructField('partition',T.IntegerType()),T.StructField('offset',T.LongType()),T.StructField('kafka_timestamp',T.TimestampType()),T.StructField('payload',T.StringType())])
SILVER_SCHEMA=T.StructType([T.StructField('checkpoint_id',T.StringType()),T.StructField('batch_id',T.LongType()),T.StructField('record_id',T.StringType()),T.StructField('payload',T.StringType()),T.StructField('reason',T.StringType())])

def spark_session(kind):
    builder=(SparkSession.builder.appName('FinTelV5-'+kind)
        .master(os.getenv('SPARK_MASTER','local[2]'))
        .config('spark.driver.memory',os.getenv('SPARK_DRIVER_MEMORY','3g'))
        .config('spark.sql.session.timeZone','Asia/Kolkata')
        .config('spark.sql.shuffle.partitions','4')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.ui.enabled','false'))
    s=configure_spark_with_delta_pip(builder,extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3']).getOrCreate()
    s.sparkContext.setLogLevel('WARN')
    return s

def ensure_table(s,path,schema):
    if not (path/'_delta_log').exists():
        s.createDataFrame([],schema).write.format('delta').mode('errorifexists').save(str(path))

def identity(kind):
    path=DATA/(kind+'-checkpoint-id')
    if not path.exists():
        if (DATA/('checkpoint-silver-'+kind)).exists():
            raise RuntimeError('Checkpoint identity missing; restore state, do not reset')
        path.write_text(str(uuid.uuid4()))
    return path.read_text().strip()

def main():
    p=argparse.ArgumentParser()
    p.add_argument('kind',choices=['stock','news'])
    kind=p.parse_args().kind
    log_setup()
    for sig in (signal.SIGTERM,signal.SIGINT): signal.signal(sig,lambda *_:STOP.set())
    topic=STOCK_TOPIC if kind=='stock' else NEWS_TOPIC
    s=spark_session(kind)
    queries=[]
    models=None
    bronze=DATA/('bronze-'+kind)
    silver=DATA/('silver-'+kind)
    checkpoint=identity(kind)
    try:
        ensure_table(s,bronze,BRONZE_SCHEMA)
        ensure_table(s,silver,SILVER_SCHEMA)
        source=(s.readStream.format('kafka').option('kafka.bootstrap.servers',BROKER)
            .option('subscribe',topic).option('startingOffsets','earliest')
            .option('maxOffsetsPerTrigger',os.getenv('MAX_OFFSETS','500')).option('failOnDataLoss','true').load()
            .select('topic','partition','offset',F.col('timestamp').alias('kafka_timestamp'),F.col('value').cast('string').alias('payload')))
        queries.append(source.writeStream.format('delta').outputMode('append')
            .option('checkpointLocation',str(DATA/('checkpoint-bronze-'+kind)))
            .trigger(processingTime='5 seconds').start(str(bronze)))
        def process(batch_df,batch_id):
            nonlocal models
            if already_committed(checkpoint,batch_id): return
            started=now()
            # Read back committed Silver rows on retry rather than infer again.
            existing=s.read.format('delta').load(str(silver)).where((F.col('checkpoint_id')==checkpoint)&(F.col('batch_id')==batch_id))
            rows=[r.asDict() for r in existing.collect()]
            if not rows:
                records=[]
                valid_news=[]
                for r in batch_df.toLocalIterator():
                    record_id=f'{r.topic}:{r.partition}:{r.offset}'
                    reason=None
                    payload=r.payload or ''
                    try:
                        d=validate(kind,json.loads(payload))
                        if kind=='news': valid_news.append((len(records),d))
                        payload=json.dumps(d,ensure_ascii=False)
                    except (ValueError,TypeError,KeyError,OverflowError,AttributeError) as exc:
                        reason=str(exc)[:1000]
                    records.append(dict(checkpoint_id=checkpoint,batch_id=batch_id,record_id=record_id,payload=payload,reason=reason))
                if valid_news:
                    if models is None: models=Models()
                    outputs=models.infer([d['headline']+' '+d['description'] for _,d in valid_news])
                    for (i,d),(label,score,confidence,embedding) in zip(valid_news,outputs,strict=True):
                        d.update(sentiment=label,score=score,confidence=confidence,embedding=embedding)
                        records[i]['payload']=json.dumps(d,ensure_ascii=False)
                if records:
                    # Delta transaction ID prevents duplicate Silver appends on microbatch replay.
                    (s.createDataFrame(records,SILVER_SCHEMA).write.format('delta').mode('append')
                        .option('txnAppId',checkpoint).option('txnVersion',batch_id).save(str(silver)))
                    rows=[r.asDict() for r in s.read.format('delta').load(str(silver)).where((F.col('checkpoint_id')==checkpoint)&(F.col('batch_id')==batch_id)).collect()]
            # Gold sees only the committed Delta snapshot; PostgreSQL rows and audit
            # commit together. A crash between Delta and PostgreSQL is replay-safe.
            if rows: commit_batch(checkpoint,batch_id,kind,rows,started)
        queries.append(s.readStream.format('delta').option('maxFilesPerTrigger',2).load(str(bronze))
            .writeStream.foreachBatch(process).outputMode('append')
            .option('checkpointLocation',str(DATA/('checkpoint-silver-'+kind)))
            .trigger(processingTime='5 seconds').start())
        LOG.info('%s streaming ready; checkpoint=%s',kind,checkpoint)
        heartbeat(kind+'-stream','running')
        while not STOP.wait(5):
            progress=queries[0].lastProgress or {}
            silver_progress=queries[1].lastProgress or {}
            heartbeat(kind+'-stream','running',kafka_lag=lag_from_progress(progress),bronze_input=progress.get('numInputRows'),silver_input=silver_progress.get('numInputRows'),last_bronze_progress=progress.get('timestamp'),last_silver_progress=silver_progress.get('timestamp'))
            for q in queries:
                if not q.isActive:
                    raise RuntimeError(str(q.exception() or 'Streaming query stopped unexpectedly'))
    finally:
        for q in reversed(queries):
            try: q.stop()
            except Exception: LOG.exception('Query stop failed')
        s.stop()
        heartbeat(kind+'-stream','stopped')

if __name__=='__main__': main()

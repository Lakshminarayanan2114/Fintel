import os

from pyspark.sql import functions as F
from ..common.settings import DATA,MODE
from ..common.spark import delta_sink,ensure
SCHEMA='kind string,symbol string,event_id string,price double,volume double,volume_kind string,event_time string,fetched_at string,source string,timestamp_quality string,mode string,control boolean,snapshot boolean'
def build(raw):
    d=raw.withColumn('d',F.from_json('raw_payload',SCHEMA)).select('topic','partition','offset','bronze_ingested_at','raw_payload','d.*')
    for name in ('event_time','fetched_at'):
        value=F.col(name)
        d=d.withColumn(name,F.when(value.rlike(r'(?:Z|[+-][0-9]{2}:[0-9]{2})$'),F.try_to_timestamp(value)))
    valid=(F.col('event_id').isNotNull() & F.col('symbol').isNotNull() & F.col('event_time').isNotNull() &
        F.col('fetched_at').isNotNull() & ((F.col('control')==True) | ((F.col('mode')==MODE)&(F.col('price')>0)&~F.isnan('price')&(F.col('price')<float('inf')))))
    return d.withColumn('valid',F.coalesce(valid,F.lit(False)))
def start(s):
    d=build(s.readStream.format('delta').load(str(DATA/'bronze'/'stock')))
    good=(d.where('valid').withWatermark('event_time','10 minutes').dropDuplicatesWithinWatermark(['event_id'])
          .drop('raw_payload','valid').withColumn('silver_processed_at',F.current_timestamp()))
    bad=d.where('NOT valid')
    gp=DATA/'silver'/'stock'; bp=DATA/'silver'/'stock_rejected'
    ensure(s,gp,good.schema); ensure(s,bp,bad.schema)
    reject_trigger=os.getenv('STOCK_REJECT_TRIGGER_SECONDS','30')+' seconds'
    return [delta_sink(good,'silver_stock',gp),delta_sink(bad,'silver_stock_rejected',bp,reject_trigger)]

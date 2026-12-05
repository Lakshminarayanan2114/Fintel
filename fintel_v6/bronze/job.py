from pyspark.sql import functions as F
from ..common.settings import BROKER,DATA,STOCK_TOPIC,NEWS_TOPIC
from ..common.spark import ensure,delta_sink
import os
def start(spark,kind):
    topic=STOCK_TOPIC if kind=='stock' else NEWS_TOPIC
    cap=os.getenv('STOCK_MAX_OFFSETS','1000') if kind=='stock' else os.getenv('NEWS_MAX_OFFSETS','16')
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',BROKER).option('subscribe',topic)
        .option('startingOffsets','earliest').option('failOnDataLoss','true').option('maxOffsetsPerTrigger',cap).load()
        .select('topic','partition','offset',F.col('timestamp').alias('kafka_timestamp'),
                F.col('key').cast('string').alias('kafka_key'),F.col('value').cast('string').alias('raw_payload'),
                F.current_timestamp().alias('bronze_ingested_at')))
    path=DATA/'bronze'/kind
    ensure(spark,path,raw.schema)
    return delta_sink(raw,'bronze_'+kind,path)

"""Raw Kafka ingestion; optional transactional Arrow writer for local Delta."""
import json
import os
import time

from pyspark.sql import functions as F
from ..audit.log import record
from ..common.settings import BROKER, DATA, STOCK_TOPIC, NEWS_TOPIC, flag, now
from ..common.spark import append_arrow_transaction, ensure, delta_sink


def arrow_sink(raw, name, path):
    import pyarrow as arrow
    from deltalake import DeltaTable
    from pyspark.sql.pandas.types import to_arrow_schema

    checkpoint = DATA / 'checkpoints' / name
    schema = to_arrow_schema(raw.schema)
    table = DeltaTable(str(path))
    query_id = None

    def process(batch, batch_id):
        nonlocal query_id
        started, timer = now(), time.perf_counter()
        try:
            if query_id is None:
                query_id = json.loads((checkpoint / 'metadata').read_text())['id']
            # Materialize the bounded Kafka batch once. No parsing or filtering
            # here: malformed messages must also reach the raw Bronze ledger.
            rows = arrow.Table.from_batches(batch._collect_as_arrow(), schema=schema)
            collected = time.perf_counter()
            if not rows.num_rows:
                return
            committed = append_arrow_transaction(table, rows, query_id, batch_id)
            record(name + '_arrow', query_id, batch_id, started, timer,
                   status='SUCCESS' if committed else 'REPLAY_COMMITTED',
                   input_count=rows.num_rows, output_count=rows.num_rows if committed else 0,
                   collect_ms=(collected-timer)*1000,
                   delta_write_ms=(time.perf_counter()-collected)*1000)
        except Exception as exc:
            record(name + '_arrow', query_id or name, batch_id, started, timer,
                   status='FAILED', error=type(exc).__name__)
            raise

    return (raw.writeStream.queryName(name).outputMode('append').foreachBatch(process)
            .option('checkpointLocation', str(checkpoint))
            .trigger(processingTime=os.getenv('TRIGGER_SECONDS', '1')+' seconds').start())


def start(spark, kind):
    topic = STOCK_TOPIC if kind == 'stock' else NEWS_TOPIC
    cap = os.getenv('STOCK_MAX_OFFSETS', '1000') if kind == 'stock' else os.getenv('NEWS_MAX_OFFSETS', '16')
    raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', BROKER).option('subscribe', topic)
           .option('startingOffsets', 'earliest').option('failOnDataLoss', 'true').option('maxOffsetsPerTrigger', cap).load()
           .select('topic', 'partition', 'offset', F.col('timestamp').alias('kafka_timestamp'),
                   F.col('key').cast('string').alias('kafka_key'), F.col('value').cast('string').alias('raw_payload'),
                   F.current_timestamp().alias('bronze_ingested_at')))
    path = DATA / 'bronze' / kind
    ensure(spark, path, raw.schema)
    name = 'bronze_' + kind
    if flag('V6_DELTA_RS_BRONZE') and kind == 'stock':
        # Mixed Spark/delta-rs access needs raw local filesystem reads. The
        # existing Silver Arrow profile already enables this at session startup.
        if spark.sparkContext.getConf().get('spark.hadoop.fs.file.impl', '') != 'org.apache.hadoop.fs.RawLocalFileSystem':
            raise RuntimeError('V6_DELTA_RS_BRONZE requires V6_DELTA_RS_STOCK or V6_DELTA_RS_NEWS')
        return arrow_sink(raw, name, path)
    return delta_sink(raw, name, path)

import json
import os
import time

from pyspark.sql import functions as F
from ..audit.log import record
from ..common.settings import DATA, MODE, flag, now
from ..common.spark import append_arrow_transaction, delta_sink, ensure, scheduler_pool
SCHEMA='kind string,symbol string,event_id string,price double,volume double,volume_kind string,event_time string,fetched_at string,source string,timestamp_quality string,mode string,control boolean,snapshot boolean'
def build(raw):
    d=raw.withColumn('d',F.from_json('raw_payload',SCHEMA)).select('topic','partition','offset','bronze_ingested_at','raw_payload','d.*')
    for name in ('event_time','fetched_at'):
        value=F.col(name)
        d=d.withColumn(name,F.when(value.rlike(r'(?:Z|[+-][0-9]{2}:[0-9]{2})$'),F.try_to_timestamp(value)))
    valid=(F.col('event_id').isNotNull() & F.col('symbol').isNotNull() & F.col('event_time').isNotNull() &
        F.col('fetched_at').isNotNull() & ((F.col('control')==True) | ((F.col('mode')==MODE)&(F.col('price')>0)&~F.isnan('price')&(F.col('price')<float('inf')))))
    return d.withColumn('valid',F.coalesce(valid,F.lit(False)))


def arrow_sink(frame, path):
    import pyarrow as arrow
    from deltalake import DeltaTable
    from pyspark.sql.pandas.types import to_arrow_schema

    name = 'silver_stock'
    checkpoint = DATA / 'checkpoints' / name
    schema = to_arrow_schema(frame.schema)
    table = DeltaTable(str(path))
    query_id = None

    def process(batch, batch_id):
        nonlocal query_id
        if query_id is None:
            # The native Delta sink uses this same application ID. Keep it
            # across sink switches, including a retry of an already written batch.
            query_id = json.loads((checkpoint / 'metadata').read_text())['id']
        started, timer = now(), time.perf_counter()
        # Always exhaust the stateful Spark plan, including on replay.
        rows = arrow.Table.from_batches(batch._collect_as_arrow(), schema=schema)
        if not rows.num_rows:
            return
        collected = time.perf_counter()
        committed = append_arrow_transaction(table, rows, query_id, batch_id)
        finished = now()
        import pyarrow.compute as pc
        # Measure actual visibility at durable commit, not Spark's pre-write timestamp.
        valid_rows = rows.filter(pc.equal(rows['control'], False))
        ages = pc.divide(pc.cast(pc.subtract(arrow.scalar(finished, type=schema.field('bronze_ingested_at').type), valid_rows['bronze_ingested_at']), arrow.int64()), 1000.0)
        age_stats = {}
        if len(ages) and ages.null_count < len(ages):
            age_stats = dict(bronze_to_silver_batch_p95_ms=pc.quantile(ages, q=.95)[0].as_py(),
                             bronze_to_silver_max_ms=pc.max(ages).as_py(),
                             bronze_to_silver_over_2s=pc.sum(pc.cast(pc.greater_equal(ages, 2000), arrow.int64())).as_py())
        record('silver_stock_arrow', query_id, batch_id, started, timer,
               status='SUCCESS' if committed else 'REPLAY_COMMITTED',
               output_count=rows.num_rows if committed else 0,
               collect_ms=(collected-timer)*1000, delta_write_ms=(finished-started).total_seconds()*1000-(collected-timer)*1000,
               **(age_stats if committed else {}))

    return (frame.writeStream.queryName(name).outputMode('append').foreachBatch(process)
            .option('checkpointLocation', str(checkpoint))
            .trigger(processingTime=os.getenv('TRIGGER_SECONDS', '1')+' seconds').start())


def start(s):
    use_arrow = flag('V6_DELTA_RS_STOCK')
    reader = s.readStream.format('delta')
    if use_arrow:
        # Bound driver materialization during recovery. Delta admits at least
        # one file even when that file exceeds its soft byte limit.
        reader = reader.option('maxFilesPerTrigger', 16).option('maxBytesPerTrigger', '64m')
    d=build(reader.load(str(DATA/'bronze'/'stock')))
    good=(d.where('valid').withWatermark('event_time','10 minutes').dropDuplicatesWithinWatermark(['event_id'])
          .drop('raw_payload','valid').withColumn('silver_processed_at',F.current_timestamp()))
    bad=d.where('NOT valid')
    gp=DATA/'silver'/'stock'; bp=DATA/'silver'/'stock_rejected'
    ensure(s,gp,good.schema); ensure(s,bp,bad.schema)
    reject_trigger=os.getenv('STOCK_REJECT_TRIGGER_SECONDS','30')+' seconds'
    accepted=arrow_sink(good,gp) if use_arrow else delta_sink(good,'silver_stock',gp)
    with scheduler_pool(s,'background'):
        rejected=delta_sink(bad,'silver_stock_rejected',bp,reject_trigger)
    return [accepted,rejected]

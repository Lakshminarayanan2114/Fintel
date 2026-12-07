"""Silver news ledger and search-priority projection."""
import json
import logging
import os
from collections import Counter
import threading
import time
from collections import defaultdict
from datetime import timedelta, timezone

import pandas as pd
from pyspark.sql import functions as F, types as T

from ..audit.log import record
from ..common.db import connect, query
from ..common.outbox import Outbox
from ..common.settings import DATA, SILVER_LIMIT_MS, now, flag
from ..common.spark import append_arrow_transaction, ensure, lineage, scheduler_pool
from ..gold.serving import news_rows
from .news_decisions import Decisions, validate

LOG = logging.getLogger(__name__)

SCHEMA=T.StructType(
    [T.StructField(k,T.StringType()) for k in ('topic','article_id','symbol','headline','text','publisher','url','outcome','canonical_id','content_hash','sentiment','model','reason','query_id')]
    +[T.StructField('partition',T.IntegerType()),T.StructField('offset',T.LongType()),T.StructField('batch_id',T.LongType())]
    +[T.StructField(k,T.TimestampType()) for k in ('published_at','fetched_at','silver_processed_at')]
    +[T.StructField(k,T.DoubleType()) for k in ('positive','negative','neutral','score','similarity')]
    +[T.StructField('embedding',T.ArrayType(T.FloatType())),T.StructField('control',T.BooleanType()),T.StructField('historical',T.BooleanType())])


def validated(events):
    symbols = list({event.get('symbol') for event, _ in events if event.get('symbol') and (event.get('delivery_variant') in ('publisher_verified','rss_reported') or (flag('V6_RSS_DIRECT') and flag('V6_RSS_REVALIDATE_RAW') and event.get('rss_query') and event.get('publisher_url') and event.get('published_at')))})
    aliases = {row['symbol']: row['aliases'] for row in query(
        'SELECT symbol,aliases FROM securities WHERE listed AND symbol=ANY(%s)', (symbols,))} if symbols else {}
    groups = defaultdict(list)
    rejected = []
    for event, metadata in events:
        try:
            row = dict(metadata, **validate(event, aliases.get(event.get('symbol'), [])))
            if row.get('control') or row.get('outcome') == 'PENDING_VERIFICATION':
                rejected.append(row)
            else:
                groups[row['symbol']].append(row)
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            rejected.append(dict(metadata, article_id=event.get('article_id'), symbol=event.get('symbol'),
                                 outcome='REJECTED', reason=str(exc)[:250]))
    return groups, rejected


def priority_loop(decisions, stop):
    outbox = Outbox('news')
    while not stop.is_set():
        try:
            queued = outbox.priority_batch()
            if not queued:
                stop.wait(.2)
                continue
            started = now()
            perf = time.perf_counter()
            groups, _ = validated([(json.loads(body), {}) for _, _, body in queued])
            output = 0
            for symbol, rows in groups.items():
                with connect() as c:
                    resolved = decisions.resolve(c, symbol, rows)
                    output += news_rows(c, [r for r in resolved if r['outcome'] == 'CANONICAL'], alert=False)
            outbox.finish_priority([ident for ident, _, _ in queued])
            record('priority_news', 'priority-news', time.time_ns(), started, perf,
                   input_count=len(queued), output_count=output)
        except Exception:
            LOG.exception('Priority classification failed; pending articles retained')
            stop.wait(2)


def ledger_writer(spark, path, query_id):
    if flag('V6_DELTA_RS_NEWS'):
        import pyarrow as arrow
        from deltalake import DeltaTable
        from pyspark.sql.pandas.types import to_arrow_schema

        table=DeltaTable(str(path))
        schema=to_arrow_schema(SCHEMA)

        def write(rows, batch_id):
            append_arrow_transaction(table, arrow.Table.from_pylist(rows, schema=schema), query_id, batch_id)

        return write,table.transaction_version(query_id)

    def write(rows, batch_id):
        # Explicit object columns preserve nullable vectors and integer offsets.
        columns=SCHEMA.fieldNames()
        frame=pd.DataFrame([[row.get(name) for name in columns] for row in rows],
                           columns=columns,dtype=object)
        (spark.createDataFrame(frame,SCHEMA).coalesce(1).write.format('delta').mode('append')
         .option('txnAppId',query_id).option('txnVersion',batch_id).save(str(path)))

    return write,None


def prepare(s, stop=None):
    path = DATA / 'silver' / 'news'
    ensure(s, path, SCHEMA)
    qid = lineage('silver_news')
    ledger = s.read.format('delta').load(str(path))
    decisions = Decisions()
    # Import existing decisions once. An interrupted import is safe to retry.
    with connect() as c:
        seeded = c.execute('SELECT 1 FROM news_decision_seeds WHERE query_id=%s', (qid,)).fetchone()
    if not seeded:
        cutoff = now() - timedelta(hours=decisions.index.hours)
        history = (ledger.where(F.col('outcome').isin('CANONICAL', 'SEMANTIC_DUPLICATE')
                                & (F.col('published_at') >= F.lit(cutoff)))
                   .orderBy('batch_id', 'partition', 'offset').collect())
        decisions.seed([
            dict(r.asDict(), published_at=r.published_at.astimezone(timezone.utc),
                 fetched_at=r.fetched_at.astimezone(timezone.utc))
            for r in history
        ])
        with connect() as c:
            c.execute('INSERT INTO news_decision_seeds VALUES (%s) ON CONFLICT DO NOTHING', (qid,))
    write_ledger, committed = ledger_writer(s,path,qid)
    if committed is None:
        committed = ledger.where(F.col('query_id') == qid).agg(F.max('batch_id')).first()[0]
    last_committed = -1 if committed is None else committed
    if stop is not None:
        threading.Thread(target=priority_loop, args=(decisions, stop), name='priority-news', daemon=True).start()

    def process(batch, bid):
        nonlocal last_committed
        started = now()
        perf = time.perf_counter()
        try:
            if bid <= last_committed:
                record('silver_news', qid, bid, started, perf, status='REPLAY_COMMITTED')
                return
            events = []
            bronze_times = {}
            with scheduler_pool(batch.sparkSession,'news_path'):
                raw_rows = batch.select('topic', 'partition', 'offset', 'raw_payload', 'bronze_ingested_at').collect()
            for raw in raw_rows:
                try:
                    event = json.loads(raw.raw_payload)
                    if not isinstance(event, dict):
                        event = {}
                except (ValueError, TypeError):
                    event = {}
                metadata = dict(topic=raw.topic, partition=raw.partition, offset=raw.offset,
                                query_id=qid, batch_id=bid, control=False, historical=False)
                events.append((event, metadata))
                if raw.bronze_ingested_at is not None:
                    at = raw.bronze_ingested_at
                    bronze_times[(raw.topic, raw.partition, raw.offset)] = at.replace(tzinfo=timezone.utc) if at.tzinfo is None else at.astimezone(timezone.utc)
            if not events:
                return
            collected = time.perf_counter()
            groups, result = validated(events)
            model_timings = dict(embedding_ms=0.,finbert_ms=0.)
            for symbol, rows in groups.items():
                # Release the per-company lock between bounded inference batches.
                for i in range(0, len(rows), 8):
                    with connect() as c:
                        result.extend(decisions.resolve(c, symbol, rows[i:i+8], model_timings))
            resolved = time.perf_counter()
            finished = now()
            for row in result:
                row['silver_processed_at'] = finished
            write_ledger(result,bid)
            committed_at = now()
            write_finished = time.perf_counter()
            last_committed = bid
            ages = sorted((committed_at - bronze_times[(r['topic'], r['partition'], r['offset'])]).total_seconds()*1000
                          for r in result if not r.get('control') and (r['topic'], r['partition'], r['offset']) in bronze_times)
            age_stats = dict(bronze_to_silver_max_ms=max(ages),
                             bronze_to_silver_over_2s=sum(a >= 2000 for a in ages),
                             bronze_to_silver_records=len(ages)) if ages else {}
            record('silver_news', qid, bid, started, perf, input_count=len(events), output_count=len(result),
                   canonical=sum(r['outcome'] == 'CANONICAL' for r in result),
                   outcome_counts=dict(Counter(r['outcome'] for r in result)),
                   rejection_reasons=dict(Counter(r.get('reason','unknown') for r in result if r['outcome']=='REJECTED')),
                   historical_canonical=sum(r['outcome']=='CANONICAL' and bool(r.get('historical')) for r in result),
                   exact_duplicates=sum(r['outcome'] == 'EXACT_DUPLICATE' for r in result),
                   semantic_duplicates=sum(r['outcome'] == 'SEMANTIC_DUPLICATE' for r in result),
                   rejected_count=sum(r['outcome'] == 'REJECTED' for r in result),
                collect_ms=round((collected-perf)*1000,1),
                resolve_ms=round((resolved-collected)*1000,1),
                delta_write_ms=round((write_finished-resolved)*1000,1),
                   semantic_enabled=decisions.index.enabled, spec_limit_ms=SILVER_LIMIT_MS,
                   ledger_writer='delta-rs' if flag('V6_DELTA_RS_NEWS') else 'spark',
                   within_spec=(write_finished-perf)*1000 < SILVER_LIMIT_MS, **model_timings, **age_stats)
        except Exception as exc:
            record('silver_news', qid, bid, started, perf, status='FAILED', error=type(exc).__name__)
            raise

    def launch():
        from .committed_files import reader
        return (reader(s, 'news', int(os.getenv('NEWS_MAX_FILES', '2')))
                .writeStream.queryName('silver_news')
                .foreachBatch(process).outputMode('append')
                .option('checkpointLocation', str(DATA / 'checkpoints' / 'silver_news'))
                .trigger(processingTime=os.getenv('TRIGGER_SECONDS', '1') + ' seconds').start())
    return launch


def start(s):
    return prepare(s)()

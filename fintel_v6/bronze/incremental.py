"""Recoverable Python Kafka -> raw Delta ingestion.

A pending offset manifest is fsynced before the Delta transaction. On restart
the transaction marker decides whether to advance or replay those offsets.
Spark's old checkpoint is read only during migration and never overwritten.
"""
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from kafka import KafkaConsumer, TopicPartition

from ..audit.log import record
from ..common.settings import BROKER, DATA, STOCK_TOPIC, NEWS_TOPIC, now
from ..common.spark import append_arrow_transaction

LOG = logging.getLogger(__name__)
SCHEMA = pa.schema([
    ('topic', pa.string()), ('partition', pa.int32()), ('offset', pa.int64()),
    ('kafka_timestamp', pa.timestamp('us', tz='UTC')), ('kafka_key', pa.string()),
    ('raw_payload', pa.string()), ('bronze_ingested_at', pa.timestamp('us', tz='UTC')),
])


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix('.tmp')
    with temp.open('w') as f:
        json.dump(value, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def spark_offsets(checkpoint, table, topic):
    """Use the last committed offset or a later durable Delta transaction."""
    commits = [int(p.name) for p in (checkpoint/'commits').glob('*') if p.name.isdigit()]
    meta = checkpoint/'metadata'
    if not meta.exists():
        if table.version() > 0:
            raise RuntimeError('Existing Bronze has no Spark checkpoint; migration refused')
        return None
    qid = json.loads(meta.read_text())['id']
    txn = table.transaction_version(qid)
    committed = max(commits, default=-1)
    batch = max(committed, txn if txn is not None else -1)
    if batch < 0:
        if table.version() > 0:
            raise RuntimeError('Cannot establish existing Bronze offsets')
        return None
    lines = (checkpoint/'offsets'/str(batch)).read_text().splitlines()
    offsets = json.loads(lines[2])[topic]
    return {str(k): int(v) for k,v in offsets.items()}


def initialize(kind):
    path = DATA/'bronze'/kind
    if not (path/'_delta_log').exists():
        write_deltalake(str(path), pa.Table.from_batches([], schema=SCHEMA))
    return path


def recover(state, table):
    pending = state.get('pending')
    if pending:
        committed = table.transaction_version(state['id'])
        if committed is not None and committed >= pending['batch']:
            state['offsets'] = pending['end']
            state['batch'] = pending['batch'] + 1
            state['pending'] = None
    return state


def run(kind, stop):
    topic = STOCK_TOPIC if kind == 'stock' else NEWS_TOPIC
    name = 'bronze_'+kind
    path = initialize(kind)
    table = DeltaTable(str(path))
    checkpoint = DATA/'checkpoints'/name
    state_path = DATA/'checkpoints'/(name+'_python')/'state.json'
    consumer = KafkaConsumer(bootstrap_servers=BROKER, enable_auto_commit=False,
                             auto_offset_reset='none', group_id=None,
                             # Fetch responses include protocol overhead beyond record data.
                             fetch_max_bytes=4*1024*1024,
                             max_partition_fetch_bytes=1024*1024,
                             receive_message_max_bytes=64*1024*1024,
                             receive_buffer_bytes=256*1024)
    try:
        parts = consumer.partitions_for_topic(topic)
        if not parts:
            raise RuntimeError('Kafka topic has no partitions: '+topic)
        tps = [TopicPartition(topic,p) for p in sorted(parts)]
        consumer.assign(tps)
        beginning = consumer.beginning_offsets(tps)
        end = consumer.end_offsets(tps)
        if state_path.exists():
            state = recover(json.loads(state_path.read_text()), table)
        else:
            offsets = spark_offsets(checkpoint,table,topic)
            if offsets is None:
                offsets = {str(tp.partition):beginning[tp] for tp in tps}
            state = dict(id=uuid.uuid4().hex, batch=0, offsets=offsets,pending=None)
        if set(state['offsets']) != {str(tp.partition) for tp in tps}:
            raise RuntimeError('Kafka partition layout changed; migration refused')
        for tp in tps:
            offset = state['offsets'][str(tp.partition)]
            if not beginning[tp] <= offset <= end[tp]:
                raise RuntimeError('Retained Kafka offset unavailable: '+str(tp))
            consumer.seek(tp,offset)
        atomic_json(state_path,state)
        LOG.info('PYTHON BRONZE %s resumed offsets=%s',kind,state['offsets'])
        cap = max(1,int(os.getenv('PYTHON_BRONZE_NEWS_MAX_RECORDS','5000') if kind=='news' else os.getenv('PYTHON_BRONZE_MAX_RECORDS','5000')))
        while not stop.is_set():
            started,timer=now(),time.perf_counter()
            # Aggregate arrivals into a bounded interval instead of writing one
            # tiny Delta file for every immediately available Kafka poll.
            records={}
            deadline=time.monotonic()+float(os.getenv('PYTHON_BRONZE_BATCH_SECONDS','0.75'))
            total=0
            while total<cap and not stop.is_set() and time.monotonic()<deadline:
                chunk=consumer.poll(timeout_ms=max(1,int((deadline-time.monotonic())*1000)),max_records=cap-total)
                for tp,items in chunk.items():
                    records.setdefault(tp,[]).extend(items)
                    total+=len(items)
            rows=[]
            offsets=dict(state['offsets'])
            at=now()
            for tp,items in records.items():
                for item in items:
                    rows.append(dict(topic=item.topic,partition=item.partition,offset=item.offset,
                                     kafka_timestamp=datetime.fromtimestamp(item.timestamp/1000,timezone.utc) if item.timestamp>=0 else None,
                                     kafka_key=item.key.decode('utf-8',errors='replace') if item.key is not None else None,
                                     raw_payload=item.value.decode('utf-8',errors='replace') if item.value is not None else None,
                                     bronze_ingested_at=at))
                    offsets[str(tp.partition)]=item.offset+1
            if not rows:
                continue
            # A previously uncommitted pending batch may be re-read with a
            # different boundary; no transaction exists for that batch ID.
            bid=state['batch']
            state['pending']=dict(batch=bid,end=offsets)
            atomic_json(state_path,state)
            append_arrow_transaction(table,pa.Table.from_pylist(rows,schema=SCHEMA),state['id'],bid)
            state.update(offsets=offsets,batch=bid+1,pending=None)
            atomic_json(state_path,state)
            latest=consumer.end_offsets(tps)
            record(name,state['id'],bid,started,timer,input_count=len(rows),output_count=len(rows),
                   kafka_backlog=sum(max(0,latest[tp]-offsets[str(tp.partition)]) for tp in tps),
                   writer='python-delta',within_spec=None)
    finally:
        consumer.close(autocommit=False)

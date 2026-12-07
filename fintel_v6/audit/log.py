"""Durable local audit spool; PostgreSQL mirror is asynchronous and idempotent."""
import json, logging, sqlite3, time, uuid, threading
from datetime import datetime
from psycopg.types.json import Jsonb
from ..common.settings import DATA,RUN,now
from ..common.db import connect
LOG=logging.getLogger(__name__)
PATH=DATA/'audit.sqlite'
def db():
    c=sqlite3.connect(PATH,timeout=10)
    c.execute('PRAGMA journal_mode=WAL')
    c.execute('CREATE TABLE IF NOT EXISTS pending(id TEXT PRIMARY KEY,payload TEXT NOT NULL)')
    return c
def record(stage,query_id,batch_id,start,started_perf,status='SUCCESS',input_count=None,output_count=None,completion_time=None,duration_override_ms=None,**details):
    elapsed=(time.perf_counter()-started_perf)*1000 if duration_override_ms is None else duration_override_ms
    attempt=uuid.uuid4().hex
    payload=dict(run_id=RUN,query_id=str(query_id),batch_id=int(batch_id),attempt_id=attempt,stage=stage,status=status,
        started_at=start.isoformat(),completed_at=(completion_time or now()).isoformat(),duration_ms=elapsed,input_count=input_count,output_count=output_count,
        exact_duplicates=details.pop('exact_duplicates',None),semantic_duplicates=details.pop('semantic_duplicates',None),
        rejected_count=details.pop('rejected_count',None),late_records=details.pop('late_records',None),
        watermark_dropped=details.pop('watermark_dropped',None),details=details)
    with db() as c:
        c.execute('INSERT INTO pending VALUES(?,?)',(attempt,json.dumps(payload,default=str)))
    LOG.info('========== %s | %s | batch=%s input=%s output=%s duration=%.1fms (%.3fs) %s ==========',stage.upper(),status,batch_id,input_count,output_count,elapsed,elapsed/1000,details)
    return elapsed
def drain():
    with db() as c:
        rows=c.execute('SELECT id,payload FROM pending LIMIT 200').fetchall()
    if not rows: return 0
    values=[]
    cols=('run_id','query_id','batch_id','attempt_id','stage','status','started_at','completed_at','duration_ms','input_count','output_count','exact_duplicates','semantic_duplicates','rejected_count','late_records','watermark_dropped','details')
    for ident,raw in rows:
        d=json.loads(raw)
        values.append(tuple(Jsonb(d[k]) if k=='details' else d[k] for k in cols))
    with connect() as c:
        with c.cursor() as cur:
            cur.executemany('INSERT INTO batch_audit ('+','.join(cols)+') VALUES ('+','.join(['%s']*len(cols))+') ON CONFLICT DO NOTHING',values)
    # File output is downstream of durable SQL audit; an unavailable log file cannot block processing.
    try:
        from .summary import write_batch
        for _,raw in rows: write_batch(json.loads(raw))
    except Exception:
        LOG.exception('Separate performance log unavailable; SQL audit retained')
    with db() as c:
        c.executemany('DELETE FROM pending WHERE id=?',[(r[0],) for r in rows])
    return len(rows)
def loop(stop):
    while not stop.is_set():
        try: drain()
        except Exception as exc: LOG.warning('Audit spool pending: %s',type(exc).__name__)
        stop.wait(1)

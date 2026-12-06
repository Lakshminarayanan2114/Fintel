"""Durable bounded publisher workers owned by the news producer."""
import hashlib
import json
import logging
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import timedelta

import requests

from ..audit.log import record
from .publisher import recent_limit, verify
from .settings import now, parse_time

LOG = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
LEASE_SECONDS = 120


def jobs(events, aliases, urgent):
    queued = time.time()
    rows = []
    for event in events:
        url = event.get('original_url') or event['url']
        ident = hashlib.sha256((event['symbol']+'\0'+url).encode()).hexdigest()
        rows.append((ident,json.dumps(event),json.dumps(aliases),int(urgent)*2+int(bool(event.get('original_url'))),queued,queued))
    return rows


def claim(conn, urgent):
    clock = time.time()
    row = conn.execute("""SELECT id FROM verification_jobs
        WHERE state IN ('READY','VERIFIED') AND urgent>=? AND ready<=? AND lease<=?
        ORDER BY urgent DESC,ready LIMIT 1""",(2 if urgent else 0,clock,clock)).fetchone()
    if not row:
        return None
    with conn:
        return conn.execute("""UPDATE verification_jobs SET lease=?
            WHERE id=? AND state IN ('READY','VERIFIED') AND lease<=? AND ready<=?
            RETURNING *""",(clock+LEASE_SECONDS,row['id'],clock,clock)).fetchone()


def classify_error(exc):
    if isinstance(exc, requests.HTTPError):
        code = exc.response.status_code if exc.response is not None else 0
        return f'HTTP_{code}', code == 429 or code >= 500
    if isinstance(exc, (OSError,requests.RequestException)):
        return type(exc).__name__, True
    return str(exc) if type(exc) is ValueError and len(str(exc)) <= 100 else type(exc).__name__, False


def verify_one(conn, job, outbox, topic):
    event = json.loads(job['body'])
    started, perf = now(), time.perf_counter()
    if job['state'] == 'VERIFIED':
        result = json.loads(job['result'])
        attempt = job['attempts']
        network_ms = None
    else:
        attempt = min(MAX_ATTEMPTS,job['attempts']+1)
        with conn:
            conn.execute('UPDATE verification_jobs SET attempts=? WHERE id=?',(attempt,job['id']))
        try:
            if job['attempts'] >= MAX_ATTEMPTS:
                raise ValueError('verification retry limit exhausted')
            result = verify(event,json.loads(job['aliases']))
        except (ValueError,OSError,requests.RequestException) as exc:
            reason, retryable = classify_error(exc)
            retry = retryable and attempt < MAX_ATTEMPTS
            with conn:
                conn.execute("""UPDATE verification_jobs SET state=?,ready=?,lease=0,error=?,completed=?
                    WHERE id=?""",('READY' if retry else 'TERMINAL',
                                   time.time()+2**attempt,reason,None if retry else time.time(),job['id']))
            record('publisher_verification',event['symbol'],time.time_ns(),started,perf,
                   status='RETRY' if retry else 'PENDING_VERIFICATION',input_count=1,output_count=0,
                   reason=reason,attempt=attempt,network_ms=(time.perf_counter()-perf)*1000,
                   queue_age_ms=(started.timestamp()-job['queued'])*1000)
            return
        network_ms = (time.perf_counter()-perf)*1000
        with conn:
            conn.execute("UPDATE verification_jobs SET state='VERIFIED',result=?,error=NULL WHERE id=?",
                         (json.dumps(result),job['id']))
    as_of = now()
    recent = as_of-parse_time(result['publisher_published_at']) <= timedelta(hours=recent_limit(as_of))
    # The result is durable before submission. Replaying it uses the exact same delivery ID.
    outbox.put(topic,[result],urgent=[result] if job['urgent']>=2 and recent else ())
    with conn:
        conn.execute("UPDATE verification_jobs SET state='DONE',lease=0,completed=? WHERE id=?",
                     (time.time(),job['id']))
    record('publisher_verification',event['symbol'],time.time_ns(),started,perf,input_count=1,output_count=1,
           attempt=attempt,network_ms=network_ms,queue_age_ms=(started.timestamp()-job['queued'])*1000)


def worker(outbox, topic, stop, urgent):
    with closing(sqlite3.connect(outbox.path,timeout=10)) as conn:
        conn.row_factory=sqlite3.Row
        while not stop.is_set():
            try:
                job=claim(conn,urgent)
                if job:
                    verify_one(conn,job,outbox,topic)
                else:
                    stop.wait(.4)
            except Exception:
                LOG.exception('Publisher verification worker will retry its durable lease')
                stop.wait(2)


def start(outbox, topic, stop):
    with closing(outbox.db()):
        pass
    pool=ThreadPoolExecutor(max_workers=10,thread_name_prefix='publisher')
    for n in range(10):
        pool.submit(worker,outbox,topic,stop,n>=6)
    return pool

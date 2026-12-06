"""Bounded sending loop. Accepted events survive broker disconnects on disk."""
import sqlite3,json,time,logging,uuid
from kafka import KafkaProducer
from kafka.errors import KafkaError
from .settings import DATA,BROKER,now,IST,parse_time
from ..audit.log import record
LOG=logging.getLogger(__name__)
class Outbox:
    def __init__(self,kind): self.path=DATA/(kind+'-outbox.sqlite'); self.kind=kind
    def db(self):
        c=sqlite3.connect(self.path,timeout=10)
        c.execute('PRAGMA journal_mode=WAL')
        c.execute('CREATE TABLE IF NOT EXISTS pending(id TEXT PRIMARY KEY,topic TEXT,k TEXT,body TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS seen(id TEXT PRIMARY KEY,created REAL)')
        if self.kind == 'news':
            c.execute('CREATE INDEX IF NOT EXISTS seen_created ON seen(created)')
            c.execute('CREATE TABLE IF NOT EXISTS priority_news(id TEXT PRIMARY KEY, symbol TEXT, body TEXT)')
            c.execute('CREATE INDEX IF NOT EXISTS priority_news_symbol ON priority_news(symbol)')
            c.execute('CREATE TABLE IF NOT EXISTS urgent_delivery(id TEXT PRIMARY KEY)')
            c.execute("""CREATE TABLE IF NOT EXISTS verification_jobs(
                id TEXT PRIMARY KEY,body TEXT NOT NULL,aliases TEXT NOT NULL,urgent INTEGER NOT NULL,
                queued REAL NOT NULL,ready REAL NOT NULL,lease REAL NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL DEFAULT 'READY',
                result TEXT,error TEXT,completed REAL)""")
            c.execute('CREATE INDEX IF NOT EXISTS verification_ready ON verification_jobs(state,urgent,ready)')
        return c
    def put(self,topic,events,urgent=(),verification=()):
        with self.db() as c:
            priority_rows={}
            for e in events:
                # Delivery identity includes the fetch so Bronze keeps each
                # upstream observation and Silver can measure exact duplicates.
                ident=e.get('publication_id') or e.get('delivery_id') or uuid.uuid4().hex
                if e['kind']=='news' and not e.get('control'):
                    ident=e['article_id']+':'+e['symbol']+':'+e['fetched_at']
                    if e.get('delivery_variant'):
                        ident += ':'+e['delivery_variant']
                    if not c.execute('INSERT OR IGNORE INTO seen VALUES(?,?)',(ident,time.time())).rowcount: continue
                # ISO offsets are machine-readable; preserve raw RSS metadata.
                # Delivery identity is computed before timestamp serialization.
                payload=dict(e)
                for key in ('event_time','fetched_at','published_at','publisher_published_at','publisher_modified_at','verified_at'):
                    if payload.get(key):
                        try: payload[key]=parse_time(payload[key]).astimezone(IST).isoformat()
                        except (ValueError,TypeError): pass
                body=json.dumps(payload,default=str)
                c.execute('INSERT OR IGNORE INTO pending VALUES(?,?,?,?)',(ident,topic,e['symbol'],body))
                if urgent and e['kind']=='news' and not e.get('control'):
                    priority_rows[e['article_id'],e['symbol'],e['fetched_at']]=(ident,e['symbol'],body)
            for e in urgent:
                row=priority_rows.get((e['article_id'],e['symbol'],e['fetched_at']))
                if row:
                    c.execute('INSERT OR IGNORE INTO priority_news VALUES(?,?,?)',row)
                    c.execute('INSERT OR IGNORE INTO urgent_delivery VALUES(?)',(row[0],))
            if verification:
                c.executemany("""INSERT INTO verification_jobs(id,body,aliases,urgent,queued,ready)
                    VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                    urgent=max(verification_jobs.urgent,excluded.urgent),
                    body=CASE WHEN verification_jobs.state='DONE' THEN excluded.body ELSE verification_jobs.body END,
                    queued=CASE WHEN verification_jobs.state='DONE' THEN excluded.queued ELSE verification_jobs.queued END,
                    ready=CASE WHEN verification_jobs.state='DONE' THEN excluded.ready ELSE verification_jobs.ready END,
                    attempts=CASE WHEN verification_jobs.state='DONE' THEN 0 ELSE verification_jobs.attempts END,
                    state=CASE WHEN verification_jobs.state='DONE' THEN 'READY' ELSE verification_jobs.state END,
                    result=CASE WHEN verification_jobs.state='DONE' THEN NULL ELSE verification_jobs.result END
                    WHERE verification_jobs.state IN ('READY','VERIFIED')
                       OR (verification_jobs.state='DONE' AND verification_jobs.completed<=excluded.queued-1800)""", verification)
            if self.kind=='news':
                c.execute('DELETE FROM seen WHERE created<?',(time.time()-7*86400,))
    def priority_batch(self, limit=4):
        with self.db() as c:
            return c.execute("""SELECT p.id,p.symbol,p.body FROM priority_news p JOIN (
                SELECT min(rowid) AS first_id FROM priority_news GROUP BY symbol
                ORDER BY first_id LIMIT ?
            ) first ON p.rowid=first.first_id ORDER BY p.rowid""", (limit,)).fetchall()

    def finish_priority(self, ids):
        with self.db() as c:
            c.executemany('DELETE FROM priority_news WHERE id=?', [(ident,) for ident in ids])

    def send_loop(self,stop):
        producer=None; last=time.monotonic(); sent=0; batch=0; started=now(); perf=time.perf_counter()
        in_flight={}
        try:
            while not stop.is_set():
                try:
                    if producer is None:
                        producer=KafkaProducer(bootstrap_servers=BROKER,acks='all',enable_idempotence=True,
                                               linger_ms=10,max_block_ms=5000,request_timeout_ms=10000)
                    if not in_flight:
                        with self.db() as c:
                            if self.kind=='news':
                                rows=c.execute('SELECT p.* FROM pending p LEFT JOIN urgent_delivery u ON p.id=u.id ORDER BY (u.id IS NOT NULL) DESC,p.rowid LIMIT 64').fetchall()
                            else:
                                rows=c.execute('SELECT * FROM pending ORDER BY rowid LIMIT 500').fetchall()
                        for ident,topic,key,body in rows:
                            in_flight[ident]=producer.send(topic,key=key.encode(),value=body.encode())
                    done=[]
                    try:
                        for ident,future in in_flight.items():
                            future.get(timeout=12)
                            done.append((ident,))
                    finally:
                        if done:
                            with self.db() as c:
                                c.executemany('DELETE FROM pending WHERE id=?',done)
                                if self.kind=='news': c.executemany('DELETE FROM urgent_delivery WHERE id=?',done)
                            sent+=len(done)
                            for ident, in done:
                                del in_flight[ident]
                        # Keep a timed-out wait attached to its unresolved send.
                        # Retry completed failures from the durable outbox.
                        in_flight={ident:future for ident,future in in_flight.items() if not future.failed()}
                    if time.monotonic()-last>=5:
                        with self.db() as c: pending=c.execute('SELECT count(*) FROM pending').fetchone()[0]
                        record('producer_'+self.kind,'producer-'+self.kind,batch,started,perf,input_count=sent,output_count=sent,pending=pending)
                        last=time.monotonic(); batch+=1; sent=0; started=now(); perf=time.perf_counter()
                    if not in_flight and not done: stop.wait(.05)
                except Exception as exc:
                    LOG.warning('%s broker unavailable; outbox retained: %s',self.kind,type(exc).__name__)
                    # The client reconnects automatically. Closing during an
                    # outage can raise from its flush and kill the sender.
                    stop.wait(2)
        finally:
            if producer:
                try:
                    producer.close(timeout=3)
                except KafkaError as exc:
                    LOG.warning('%s producer shutdown left outbox pending: %s',self.kind,type(exc).__name__)

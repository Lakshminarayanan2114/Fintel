"""Best-effort producer previews, never a substitute for Silver or Gold.
The stock path sees actual generated events after durable outbox insertion.
The news path sees discovered RSS entries; source/relevance checks are applied,
but they have not completed Silver deduplication or FinBERT classification.
A bounded buffer can drop preview entries only, never Kafka/Delta events.
"""
import logging,threading,time
from .db import connect
from .settings import parse_time,flag
from .news import clean,discovery_status
LOG=logging.getLogger(__name__)

def eligible_news(event, aliases):
    return discovery_status(event, aliases) == 'TRUSTED_PENDING'

class Preview:
    def __init__(self,kind,stop):
        self.kind=kind; self.stop=stop; self.enabled=flag('V6_PRODUCER_PREVIEW',True)
        self.lock=threading.Lock(); self.pending={}
        if self.enabled:
            threading.Thread(target=self.run,daemon=True,name=kind+'-preview').start()
    def offer(self,events):
        if not self.enabled: return
        with self.lock:
            for e in events:
                if e.get('control'): continue
                key=e['symbol'] if self.kind=='stock' else (e['symbol'],e['article_id'])
                self.pending[key]=e
            # Bounded preview only. Durable outbox is independent.
            while len(self.pending)>1000:
                self.pending.pop(next(iter(self.pending)))
    def run(self):
        aliases={}; last_alias=0.
        while not self.stop.wait(.5 if self.kind=='stock' else 2):
            with self.lock:
                events=list(self.pending.values()); self.pending.clear()
            if not events: continue
            try:
                with connect() as c:
                    if self.kind=='stock':
                        vals=[]
                        for e in events:
                            t=parse_time(e['event_time'])
                            vals.append((e['symbol'],t.replace(microsecond=0),t,e['price'],e['source']))
                        with c.cursor() as cur:
                            cur.executemany("""INSERT INTO preview_market_samples VALUES(%s,%s,%s,%s,%s)
                                ON CONFLICT(symbol,sample_at) DO UPDATE SET event_time=excluded.event_time,price=excluded.price,source=excluded.source
                                WHERE excluded.event_time>=preview_market_samples.event_time""",vals)
                    else:
                        if not aliases or time.monotonic()-last_alias>300:
                            aliases={r['symbol']:r['aliases'] for r in c.execute('SELECT symbol,aliases FROM securities WHERE listed')}
                            last_alias=time.monotonic()
                        missing = list({e['symbol'] for e in events} - aliases.keys())
                        if missing:
                            aliases.update({r['symbol']:r['aliases'] for r in c.execute(
                                'SELECT symbol,aliases FROM securities WHERE listed AND symbol=ANY(%s)', (missing,))})
                        vals=[]
                        for e in events:
                            status=discovery_status(e,aliases.get(e['symbol'],[]))
                            if status:
                                vals.append((e['article_id'],e['symbol'],clean(e['headline']),e.get('publisher'),e['url'],parse_time(e['published_at']) if e.get('published_at') else None,parse_time(e['fetched_at']),status))
                        with c.cursor() as cur:
                            cur.executemany("""INSERT INTO preview_news(article_id,symbol,headline,publisher,url,published_at,discovered_at,source_status) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
                                ON CONFLICT(article_id,symbol) DO UPDATE SET discovered_at=least(preview_news.discovered_at,excluded.discovered_at),source_status=excluded.source_status""",vals)
            except Exception as exc:
                LOG.warning('Optional %s preview unavailable: %s',self.kind,type(exc).__name__)

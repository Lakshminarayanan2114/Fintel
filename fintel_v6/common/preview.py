"""Best-effort producer previews, never a substitute for Silver or Gold.
The stock path sees actual generated events after durable outbox insertion.
The news path sees discovered RSS entries; source/relevance checks are applied,
but they have not completed Silver deduplication or FinBERT classification.
A bounded buffer can drop preview entries only, never Kafka/Delta events.
"""
import logging,threading,time
from urllib.parse import urlparse
from datetime import timedelta
from .db import connect
from .settings import parse_time,now,flag
from .news import clean,relevant,source_policy,discovery_status
LOG=logging.getLogger(__name__)

def eligible_news(event,aliases):
    if event.get('control'): return False
    headline=clean(event.get('headline'))
    url=urlparse(str(event.get('url') or ''))
    if not headline or url.scheme not in ('http','https') or not url.hostname: return False
    if source_policy(event.get('publisher_url',''),event.get('url',''),event.get('publisher') or '')!='trusted': return False
    if not relevant(headline+' '+clean(event.get('raw_text')),aliases): return False
    try:
        return parse_time(event['published_at'])<=parse_time(event['fetched_at'])+timedelta(minutes=1)
    except (KeyError,TypeError,ValueError): return False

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
        aliases={}; last_alias=0.; last_prune=0.
        while not self.stop.wait(2):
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
                        vals=[]
                        for e in events:
                            status=discovery_status(e,aliases.get(e['symbol'],[]))
                            if status:
                                vals.append((e['article_id'],e['symbol'],clean(e['headline']),e.get('publisher'),e['url'],parse_time(e['published_at']),parse_time(e['fetched_at']),status))
                        with c.cursor() as cur:
                            cur.executemany("""INSERT INTO preview_news(article_id,symbol,headline,publisher,url,published_at,discovered_at,source_status) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
                                ON CONFLICT(article_id,symbol) DO UPDATE SET discovered_at=excluded.discovered_at,source_status=excluded.source_status""",vals)
                    if time.monotonic()-last_prune>300:
                        if self.kind=='stock': c.execute("DELETE FROM preview_market_samples WHERE sample_at<now()-interval '2 hours'")
                        else: c.execute("DELETE FROM preview_news WHERE published_at<now()-interval '7 days'")
                        last_prune=time.monotonic()
            except Exception as exc:
                LOG.warning('Optional %s preview unavailable: %s',self.kind,type(exc).__name__)

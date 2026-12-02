"""Acknowledged, durable Kafka outbox and independent stock/RSS collectors."""
import argparse
import calendar
import concurrent.futures
import json
import logging
import os
import signal
import sqlite3
import threading
from datetime import datetime, timedelta
from urllib.parse import urlencode
import feedparser
import requests
from kafka import KafkaProducer
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from .companies import COMPANIES
from .company_filter import find_matching_companies
from .financial_filter import clean_text, evaluate_financial_news
from .core import stock_event, stable_id
from .health import heartbeat
from .settings import DATA, IST, BROKER, STOCK_TOPIC, NEWS_TOPIC, now, session_open, log_setup
LOG=logging.getLogger(__name__)
STOP=threading.Event()

def http_session():
    s=requests.Session()
    s.headers.update({'User-Agent':'Mozilla/5.0 (compatible; FinTel research dashboard)'})
    s.mount('https://',HTTPAdapter(max_retries=Retry(total=2,backoff_factor=1,status_forcelist=[500,502,503,504],respect_retry_after_header=False)))
    return s

class Outbox:
    def __init__(self, name):
        self.db=sqlite3.connect(DATA / (name+'-outbox.sqlite'),timeout=30)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY,topic TEXT,key TEXT,payload TEXT,delivered INTEGER DEFAULT 0,created TEXT)')
        self.db.execute('CREATE INDEX IF NOT EXISTS events_key_idx ON events(topic,key)')
        self.db.commit()
    def put(self,topic,key,payload):
        # Versioned delivery identity: corrections to provider bars are new messages;
        # refetching an unchanged article or bar is not a new market observation.
        if payload.get('kind')=='stock':
            last=self.db.execute('SELECT payload FROM events WHERE topic=? AND key=? ORDER BY rowid DESC LIMIT 1',(topic,key)).fetchone()
            if last and json.loads(last[0])['price']==payload['price']: return
            identity=stable_id(topic,key,payload['price'],payload['fetched_at'])
        else:
            identity=stable_id(topic,key,payload.get('symbols'))
        self.db.execute('INSERT OR IGNORE INTO events(id,topic,key,payload,created) VALUES(?,?,?,?,?)',(identity,topic,key,json.dumps(payload,ensure_ascii=False),now().isoformat()))
    def flush(self,producer):
        self.db.commit()
        while not STOP.is_set():
            rows=self.db.execute('SELECT id,topic,key,payload FROM events WHERE delivered=0 ORDER BY rowid LIMIT 200').fetchall()
            if not rows: break
            futures=[]
            try:
                for ident,topic,key,payload in rows:
                    futures.append((ident,producer.send(topic,key=key.encode(),value=payload.encode())))
                for ident,future in futures:
                    future.get(timeout=30)
                    self.db.execute('UPDATE events SET delivered=1 WHERE id=?',(ident,))
            finally:
                self.db.commit()
        self.db.execute('DELETE FROM events WHERE delivered=1 AND created<?',((now()-timedelta(days=14)).isoformat(),))
        self.db.commit()
    def close(self):
        self.db.commit()
        self.db.close()

def fetch_stock(symbol, days):
    """Yahoo chart endpoint, one-minute completed bars, NOT exchange trade ticks."""
    with http_session() as s:
        response=s.get('https://query1.finance.yahoo.com/v8/finance/chart/'+symbol+'.NS',params={'interval':'1m','range':str(days)+'d','includePrePost':'false'},timeout=(8,15))
        response.raise_for_status()
        result=response.json()['chart']['result'][0]
    timestamps=result.get('timestamp',[])
    prices=result['indicators']['quote'][0]['close']
    fetched=now()
    result_rows=[]
    for ts,price in zip(timestamps,prices):
        if price is None: continue
        start=datetime.fromtimestamp(ts,IST)
        end=start+timedelta(minutes=1)
        if not session_open(start) or end>fetched: continue
        origin='live' if end.date()==fetched.date() and session_open(fetched) and (fetched-end).total_seconds()<=int(os.getenv('STOCK_MAX_AGE_SECONDS','180')) else 'history'
        result_rows.append(stock_event(symbol,end.isoformat(),price,'Yahoo Finance',origin,fetched.isoformat()))
    return result_rows

def fetch_news(symbol, days):
    name=COMPANIES[symbol]['name']
    url='https://news.google.com/rss/search?'+urlencode({'q':f'"{name}" when:{days}d','hl':'en-IN','gl':'IN','ceid':'IN:en'})
    with http_session() as s:
        r=s.get(url,timeout=(8,20))
        r.raise_for_status()
    feed=feedparser.parse(r.content)
    if feed.bozo and not feed.entries: raise ValueError('Malformed RSS feed')
    fetched=now()
    cutoff=fetched-timedelta(days=days)
    accepted=[]
    for entry in feed.entries:
        try:
            headline=clean_text(entry.get('title',''))
            description=clean_text(entry.get('summary',''))
            source=clean_text(entry.get('source',{}).get('title','Google News RSS'))
            link=entry.get('link','')
            ts=entry.get('published_parsed')
            if not ts or not headline or not link: continue
            published=datetime.fromtimestamp(calendar.timegm(ts),IST)
            if published<cutoff or published>fetched: continue
            matches=sorted(set(find_matching_companies(headline,description)))
            classification=evaluate_financial_news(headline,description,source)
            if not matches or not classification.accepted: continue
            article_id=stable_id('rss',link)
            accepted.append(dict(kind='news',article_id=article_id,headline=headline,description=description,url=link,source=source,published_at=published.isoformat(),fetched_at=fetched.isoformat(),symbols=matches,category=classification.category))
        except Exception:
            LOG.exception('Invalid RSS entry for %s',symbol)
    return accepted

def collect(kind, outbox, days):
    fn=fetch_stock if kind=='stock' else fetch_news
    topic=STOCK_TOPIC if kind=='stock' else NEWS_TOPIC
    workers=max(1,min(4,int(os.getenv('FETCH_WORKERS','3'))))
    succeeded=0
    failures=[]
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        tasks={pool.submit(fn,symbol,days):symbol for symbol in COMPANIES}
        for future in concurrent.futures.as_completed(tasks):
            symbol=tasks[future]
            try:
                rows=future.result()
                for row in rows:
                    key=row.get('event_id') or row['article_id']
                    outbox.put(topic,key,row)
                outbox.db.commit()
                succeeded+=1
                LOG.info('%s %s observations/accepted articles=%d',kind,symbol,len(rows))
            except Exception:
                failures.append(symbol)
                LOG.exception('%s fetch failed for %s; other companies unaffected',kind,symbol)
    return {'successful_companies':succeeded,'failed_companies':failures}

def main():
    p=argparse.ArgumentParser()
    p.add_argument('kind',choices=['stock','news'])
    args=p.parse_args()
    log_setup()
    for sig in (signal.SIGTERM,signal.SIGINT): signal.signal(sig,lambda *_:STOP.set())
    kind=args.kind
    outbox=Outbox(kind)
    producer=None
    first=True
    last_backfill=None
    stats={}
    try:
        producer=KafkaProducer(bootstrap_servers=BROKER,acks='all',retries=5,max_in_flight_requests_per_connection=1,request_timeout_ms=30000)
        while not STOP.is_set():
            try:
                outbox.flush(producer)
                if kind=='stock':
                    # Periodic lookback heals missed sessions; never generate fake ticks.
                    today=now().date()
                    backfill=first or last_backfill!=today
                    if backfill or session_open(now()) or session_open(now()-timedelta(minutes=5)):
                        stats=collect(kind,outbox,(5 if int(os.getenv('HISTORY_DAYS','5'))>1 else 1) if backfill else 1)
                        last_backfill=today
                    interval=int(os.getenv('STOCK_POLL_SECONDS','60'))
                else:
                    stats=collect(kind,outbox,max(1,int(os.getenv('NEWS_LOOKBACK_DAYS','7'))))
                    interval=int(os.getenv('NEWS_POLL_SECONDS','300'))
                first=False
                outbox.flush(producer)
                pending=outbox.db.execute('SELECT count(*) FROM events WHERE delivered=0').fetchone()[0]
                heartbeat(kind+'-producer', 'degraded' if stats.get('failed_companies') else 'running',pending=pending,**stats)
                STOP.wait(max(5,interval))
            except Exception:
                LOG.exception('Collector failure; pending records remain in SQLite outbox')
                heartbeat(kind+'-producer','degraded',detail='Collector/outbox failure; see logs')
                STOP.wait(15)
    finally:
        heartbeat(kind+'-producer','stopped')
        outbox.close()
        if producer is not None: producer.close(timeout=30)

if __name__=='__main__': main()

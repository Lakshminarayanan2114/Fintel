"""Transactional Gold sink: the checkpoint/batch audit key is committed with the data."""
import json
import logging
import os
from datetime import timedelta
import numpy as np
from .db import connect
from .core import stable_id, freshness
from .settings import parse_time, now, session_open
LOG=logging.getLogger(__name__)

def already_committed(checkpoint,batch):
    with connect() as c:
        return bool(c.execute('SELECT 1 FROM audit_batches WHERE checkpoint_id=%s AND batch_id=%s',(checkpoint,batch)).fetchone())

def stock_write(c,d,counts):
    params=(d['event_id'],d['symbol'],d['event_time'],d['price'],d['source'],d['resolution'],d['origin'],d['fetched_at'])
    existing=c.execute('SELECT price,fetched_at FROM stock_observations WHERE event_id=%s',(d['event_id'],)).fetchone()
    if existing:
        if existing[0]==d['price'] or existing[1]>=parse_time(d['fetched_at']):
            counts['stock_repeated']+=1
            return False
        c.execute('UPDATE stock_observations SET price=%s,fetched_at=%s WHERE event_id=%s',(d['price'],d['fetched_at'],d['event_id']))
        counts['stock_corrected']+=1
    else:
        c.execute('INSERT INTO stock_observations(event_id,symbol,event_time,price,source,resolution,origin,fetched_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)',params)
        counts['stock_new']+=1
    return True

def refresh_windows(c,affected):
    # Half-open interpretation for minute closes: (start,end]. Five-minute windows sliding one minute.
    # OHLC is of observed minute closes, not exchange intrabar extrema.
    if not affected: return
    c.execute('CREATE TEMP TABLE affected_windows(symbol text,start_at timestamptz,PRIMARY KEY(symbol,start_at)) ON COMMIT DROP')
    with c.cursor() as cur:
        cur.executemany('INSERT INTO affected_windows VALUES(%s,%s) ON CONFLICT DO NOTHING',sorted(affected))
    c.execute("""
    INSERT INTO stock_metrics(symbol,window_start,window_end,open,high,low,close,observation_count)
    SELECT a.symbol,a.start_at,a.start_at+interval '5 minutes',
           (array_agg(p.price ORDER BY p.event_time))[1],max(p.price),min(p.price),
           (array_agg(p.price ORDER BY p.event_time DESC))[1],count(*)::integer
    FROM affected_windows a JOIN market_prices p ON p.symbol=a.symbol
      AND p.event_time>a.start_at AND p.event_time<=a.start_at+interval '5 minutes'
    GROUP BY a.symbol,a.start_at
    ON CONFLICT(symbol,window_start) DO UPDATE SET
      open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
      observation_count=excluded.observation_count,computed_at=clock_timestamp()
    """)
    # A window alert is independent of news; suppress historical/backfill and stale windows.
    threshold=float(os.getenv('MARKET_ALERT_PCT','1.0'))
    c.execute("""
    INSERT INTO alerts(alert_id,kind,symbol,event_time,detail)
    SELECT 'market:'||m.symbol||':'||extract(epoch from m.window_end)::text,'market',m.symbol,m.window_end,
           'Observed 5-minute close-to-close move '||round(((m.close/m.open-1)*100)::numeric,2)::text||'%'
    FROM stock_metrics m JOIN affected_windows a ON a.symbol=m.symbol AND a.start_at=m.window_start
    WHERE m.observation_count>=5 AND m.window_end<=clock_timestamp()
      AND m.window_end>=clock_timestamp()-interval '3 minutes'
      AND abs((m.close/m.open-1)*100)>=%s
    ON CONFLICT(alert_id) DO UPDATE SET detail=excluded.detail
    """,(threshold,))
    c.execute("""
    DELETE FROM alerts al USING stock_metrics m,affected_windows a
    WHERE a.symbol=m.symbol AND a.start_at=m.window_start AND al.alert_id='market:'||m.symbol||':'||extract(epoch from m.window_end)::text
      AND (m.observation_count<5 OR abs((m.close/m.open-1)*100)<%s)
    """,(threshold,))

def news_write(c,d,counts):
    article_id=d['article_id']
    inserted=c.execute("""INSERT INTO news_articles(article_id,headline,description,url,source,published_at,fetched_at,sentiment,score,confidence,embedding,category)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(article_id) DO NOTHING RETURNING article_id""",
        (article_id,d['headline'],d['description'],d['url'],d['source'],d['published_at'],d['fetched_at'],d['sentiment'],d['score'],d['confidence'],d['embedding'],d['category'])).fetchone()
    if inserted: counts['news_new']+=1
    else: counts['news_repeated']+=1
    article=c.execute('SELECT published_at,embedding,sentiment,score,available_at FROM news_articles WHERE article_id=%s',(article_id,)).fetchone()
    published,embedding,label,score,available=article
    threshold=float(os.getenv('SEMANTIC_THRESHOLD','0.90'))
    limit=max(1,int(os.getenv('SEMANTIC_MAX_CANDIDATES','2000')))
    for symbol in d['symbols']:
        mapping=c.execute('INSERT INTO article_symbols VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING symbol',(article_id,symbol)).fetchone()
        if not mapping: continue
        counts['news_mappings']+=1
        # Bounded, indexed, per-company candidate history. Article and every mapping
        # survive deduplication; only the canonical news view hides similar copies.
        candidates=c.execute("""SELECT n.article_id,n.embedding FROM news_articles n JOIN article_symbols s USING(article_id)
            WHERE s.symbol=%s AND n.article_id<>%s AND n.published_at BETWEEN %s AND %s
            AND NOT EXISTS(SELECT 1 FROM news_duplicates d WHERE d.article_id=n.article_id AND d.symbol=s.symbol)
            ORDER BY n.published_at DESC,n.article_id LIMIT %s""",(symbol,article_id,published-timedelta(hours=24),published+timedelta(hours=24),limit)).fetchall()
        if candidates:
            vector=np.asarray(embedding,dtype=np.float32)
            matrix=np.asarray([x[1] for x in candidates],dtype=np.float32)
            similarity=matrix@vector
            ix=int(np.argmax(similarity))
            if float(similarity[ix])>=threshold:
                c.execute('INSERT INTO news_duplicates VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',(article_id,symbol,candidates[ix][0],float(similarity[ix])))
                counts['news_duplicates']+=1
                continue
        if freshness(published,available,now(),int(os.getenv('FRESH_NEWS_MINUTES','15')))=='fresh' and abs(score)>=float(os.getenv('NEWS_ALERT_SCORE','0.6')):
            c.execute('INSERT INTO alerts(alert_id,kind,symbol,event_time,detail) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                (stable_id('news',article_id,symbol),'news',symbol,published,f'{label} article sentiment {score:+.2f}; not a price-impact prediction'))

def commit_batch(checkpoint,batch,kind,rows,started):
    counts={k:0 for k in ('stock_new','stock_repeated','stock_corrected','news_new','news_mappings','news_duplicates','news_repeated','invalid_records')}
    with connect() as c:
        # A single transactional writer per batch, safe even if a retry overlaps.
        c.execute('SELECT pg_advisory_xact_lock(hashtext(%s))',(checkpoint,))
        if c.execute('SELECT 1 FROM audit_batches WHERE checkpoint_id=%s AND batch_id=%s',(checkpoint,batch)).fetchone(): return
        affected=set()
        for row in rows:
            if row['reason']:
                counts['invalid_records']+=1
                c.execute('INSERT INTO dead_letters(record_id,payload,reason) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING',(row['record_id'],row['payload'],row['reason']))
                continue
            d=json.loads(row['payload'])
            if kind=='stock':
                if stock_write(c,d,counts):
                    dt=parse_time(d['event_time']).replace(second=0,microsecond=0)
                    # This collector publishes exact minute-close times.
                    for i in range(1,6):
                        start=dt-timedelta(minutes=i)
                        end=start+timedelta(minutes=5)
                        if start.date()==end.date() and session_open(start) and session_open(end-timedelta(seconds=1)):
                            affected.add((d['symbol'],start))
            else:
                news_write(c,d,counts)
        if kind=='stock': refresh_windows(c,affected)
        c.execute("""INSERT INTO audit_batches(checkpoint_id,batch_id,started_at,completed_at,kafka_records,
            stock_new,stock_repeated,stock_corrected,news_new,news_mappings,news_duplicates,invalid_records,news_repeated,stream_name,late_records)
            VALUES(%s,%s,%s,clock_timestamp(),%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,0)""",
            (checkpoint,batch,started,len(rows),counts['stock_new'],counts['stock_repeated'],counts['stock_corrected'],counts['news_new'],counts['news_mappings'],counts['news_duplicates'],counts['invalid_records'],counts['news_repeated'],kind))
    LOG.info('Gold batch %s/%s records=%d counts=%s',kind,batch,len(rows),counts)

"""Idempotent PostgreSQL projection with bounded retries for disconnects."""
import logging,time,os
from datetime import timezone
from psycopg import InterfaceError, OperationalError
from pyspark.sql import functions as F
from ..common.settings import DATA,now
from ..common.db import connect
from ..common.spark import lineage
from ..audit.log import record
LOG=logging.getLogger(__name__)
def timestamp(t):
    return t.astimezone(timezone.utc) if t is not None else None
def tup(row,cols):
    d=row.asDict() if hasattr(row,'asDict') else row
    return tuple(timestamp(d[k]) if hasattr(d[k],'tzinfo') else d[k] for k in cols)
def bulk(c,table,cols,rows,keys):
    if not rows: return
    updates=','.join(k+'=excluded.'+k for k in cols if k not in keys)
    with c.cursor() as cur:
        cur.executemany('INSERT INTO '+table+' ('+','.join(cols)+') VALUES ('+','.join(['%s']*len(cols))+') ON CONFLICT ('+','.join(keys)+') DO UPDATE SET '+updates,rows)
def commit_batch(qid,bid,write):
    for delay in (1,2,4,None):
        try:
            with connect() as c:
                lock=c.execute('INSERT INTO serving_commits(query_id,batch_id) VALUES(%s,%s) ON CONFLICT DO NOTHING',(qid,bid))
                if not lock.rowcount: return None
                return write(c)
        except (OperationalError,InterfaceError) as exc:
            if delay is None: raise
            LOG.warning('PostgreSQL serving batch %s/%s retry in %ss: %s',qid,bid,delay,type(exc).__name__)
            time.sleep(delay)

def start_stock(s):
    name='serving_stock'
    source=DATA/'silver'/'stock'
    qid=lineage(name)
    def process(batch,bid):
        started=now(); perf=time.perf_counter()
        try:
            rows=stock_rows(batch)
            output=commit_batch(qid,bid,lambda c:stock(c,rows))
            if output is not None: record(name,qid,bid,started,perf,output_count=output)
        except Exception as exc:
            record(name,qid,bid,started,perf,status='FAILED',error=type(exc).__name__)
            raise
    return (s.readStream.format('delta').load(str(source)).writeStream.queryName(name)
        .foreachBatch(process).outputMode('append').option('checkpointLocation',str(DATA/'checkpoints'/name))
        .trigger(processingTime=os.getenv('SERVING_TRIGGER','2')+' seconds').start())
def stock_rows(batch):
    df=batch.where('NOT control').withColumn('bar',F.window('event_time','1 minute'))
    # A single aggregation for latest quote and minute chart OHLC. No tick-by-tick SQL writes.
    return (df.groupBy('symbol','bar')
        .agg(F.min_by('price','event_time').alias('open'),F.max_by('price','event_time').alias('close'),
             F.min('price').alias('low'),F.max('price').alias('high'),F.count('*').alias('tick_count'),
             F.min('event_time').alias('first_event_time'),F.max('event_time').alias('last_event_time'),
             F.sum(F.when(F.col('volume_kind')=='trade',F.col('volume'))).alias('volume'),
             F.max_by(F.struct('event_id','event_time','fetched_at','price','source','volume','mode'),'event_time').alias('last'))
        .collect())

def stock(c,rows):
    with c.cursor() as cur:
        cur.executemany("""INSERT INTO market_bars(symbol,bar_start,bar_end,open,high,low,close,tick_count,volume,first_event_time,last_event_time) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(symbol,bar_start) DO UPDATE SET high=greatest(market_bars.high,excluded.high),
            low=least(market_bars.low,excluded.low),
            open=CASE WHEN market_bars.first_event_time IS NULL OR excluded.first_event_time<market_bars.first_event_time THEN excluded.open ELSE market_bars.open END,
            close=CASE WHEN market_bars.last_event_time IS NULL OR excluded.last_event_time>=market_bars.last_event_time THEN excluded.close ELSE market_bars.close END,
            first_event_time=least(market_bars.first_event_time,excluded.first_event_time),last_event_time=greatest(market_bars.last_event_time,excluded.last_event_time),
            tick_count=market_bars.tick_count+excluded.tick_count,
            volume=CASE WHEN market_bars.volume IS NULL AND excluded.volume IS NULL THEN NULL
                ELSE coalesce(market_bars.volume,0)+coalesce(excluded.volume,0) END""",
            [(r.symbol,timestamp(r.bar.start),timestamp(r.bar.end),r.open,r.high,r.low,r.close,r.tick_count,r.volume,timestamp(r.first_event_time),timestamp(r.last_event_time)) for r in rows])
        cur.executemany("""INSERT INTO latest_market(symbol,event_id,event_time,fetched_at,price,volume,source,mode,processed_at)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,statement_timestamp()) ON CONFLICT(symbol) DO UPDATE SET event_id=excluded.event_id,
            event_time=excluded.event_time,fetched_at=excluded.fetched_at,price=excluded.price,volume=excluded.volume,
            source=excluded.source,mode=excluded.mode,processed_at=excluded.processed_at
            WHERE excluded.event_time>=latest_market.event_time""",
            [(r.symbol,r.last.event_id,timestamp(r.last.event_time),timestamp(r.last.fetched_at),r.last.price,r.last.volume,r.last.source,r.last.mode) for r in rows])
        # Sample the latest observation of each symbol in this microbatch.
        cur.executemany("""INSERT INTO market_samples VALUES(%s,date_trunc('second',%s::timestamptz),%s,%s)
            ON CONFLICT(symbol,sample_at) DO UPDATE SET event_time=excluded.event_time,price=excluded.price
            WHERE excluded.event_time>=market_samples.event_time""",
            [(r.symbol,timestamp(r.last.event_time),timestamp(r.last.event_time),r.last.price) for r in rows])
    return len(rows)
def news(c,batch):
    return news_rows(c,batch.where("outcome='CANONICAL'").collect())
def news_rows(c,rows,alert=True):
    cols=('article_id','symbol','headline','publisher','url','published_at','fetched_at','available_at','sentiment','positive','negative','neutral','score','model','dedup_status')
    vals=[]
    for r in rows:
        d=r.asDict() if hasattr(r,'asDict') else dict(r); d.update(available_at=now(),dedup_status='CANONICAL'); vals.append(tup(d,cols))
    # Preserve original availability time when rebuilding this projection.
    if vals:
        updates=','.join(k+'=excluded.'+k for k in cols if k not in ('article_id','symbol','available_at'))
        with c.cursor() as cur:
            cur.executemany('INSERT INTO news ('+','.join(cols)+') VALUES ('+','.join(['%s']*len(cols))+') ON CONFLICT(article_id,symbol) DO UPDATE SET '+updates,vals)
    if not alert:
        return len(rows)
    # Fresh preliminary informational alert, not a trading recommendation.
    with c.cursor() as cur:
        cur.executemany("""INSERT INTO alerts(article_id,symbol,created_at,score,price,price_time,status)
            SELECT %s,%s,now(),%s,m.price,m.event_time,'PRELIMINARY' FROM (SELECT 1) x
            LEFT JOIN latest_market m ON m.symbol=%s AND m.event_time>=now()-interval '3 minutes'
            ON CONFLICT(article_id,symbol) DO NOTHING""",
            [(r.article_id,r.symbol,r.score,r.symbol) for r in rows if not r.historical and abs(r.score)>=.6 and (now()-timestamp(r.published_at)).total_seconds()<=600])
    return len(rows)
STOCK=('symbol','window_start','window_end','open','high','low','close','tick_count','volume','volatility')
JOIN=STOCK+('news_count','avg_sentiment','positive_count','negative_count','neutral_count','price_change_pct')
def gold(c,batch,joined):
    rows=batch.where("symbol <> '__CLOCK__'").collect(); cols=JOIN if joined else STOCK
    bulk(c,'gold_join' if joined else 'gold_stock',cols,[tup(r,cols) for r in rows],('symbol','window_start'))
    return len(rows)
def combined(s):
    """Three append-only sources, one Spark collection, idempotent SQL upserts.
    New checkpoint intentionally replays existing news/Gold snapshots.
    Stock serving retains its old checkpoint because its counters are additive.
    """
    name='serving_news_gold_v2'; qid=lineage(name)
    sources=[]
    for kind,path,condition in (
        ('news',DATA/'silver'/'news',"outcome='CANONICAL' AND reason='PUBLISHER_VERIFIED'"),
        ('gold_stock',DATA/'gold'/'stock',"symbol <> '__CLOCK__'"),
        ('gold_join',DATA/'gold'/'joined',"symbol <> '__CLOCK__'")):
        d=s.readStream.format('delta').option('maxFilesPerTrigger',32).load(str(path)).where(condition)
        sources.append(d.withColumn('_kind',F.lit(kind)))
    union=sources[0].unionByName(sources[1],allowMissingColumns=True).unionByName(sources[2],allowMissingColumns=True)
    def process(batch,bid):
        started=now(); perf=time.perf_counter()
        try:
            rows=batch.collect()
            groups={k:[] for k in ('news','gold_stock','gold_join')}
            for row in rows: groups[row['_kind']].append(row)
            def write(c):
                news_rows(c,groups['news'])
                for k,cols in (('gold_stock',STOCK),('gold_join',JOIN)):
                    bulk(c,k,cols,[tup(r,cols) for r in groups[k]],('symbol','window_start'))
                return True
            if not commit_batch(qid,bid,write): return
            for kind,items in groups.items():
                record('serving_'+kind,qid,bid,started,perf,output_count=len(items),combined_projection=True)
        except Exception as exc:
            record(name,qid,bid,started,perf,status='FAILED',error=type(exc).__name__)
            raise
    return (union.writeStream.queryName(name).foreachBatch(process).outputMode('append')
        .option('checkpointLocation',str(DATA/'checkpoints'/name))
        .trigger(processingTime=os.getenv('NEWS_GOLD_SERVING_TRIGGER','3')+' seconds').start())

def all_queries(s):
    return [start_stock(s),combined(s)]

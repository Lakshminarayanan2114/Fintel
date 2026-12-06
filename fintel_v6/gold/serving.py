"""Idempotent PostgreSQL projection with bounded retries for disconnects."""
import json
import logging,time,os,threading
from datetime import timedelta,timezone
from types import SimpleNamespace
from py4j.protocol import Py4JError
from psycopg import InterfaceError, OperationalError
from pyspark.sql import functions as F
from ..common.settings import DATA,flag,now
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
    direct_quotes=flag('V6_DIRECT_STOCK_QUOTES',True)
    def process(batch,bid):
        started=now(); perf=time.perf_counter()
        try:
            selected=[]
            if not direct_quotes:
                with connect() as c:
                    selected=leased_symbols(c)
            planned=time.perf_counter()
            rows=stock_rows_arrow(batch) if direct_quotes and flag('V6_ARROW_STOCK_BARS') else stock_rows(batch,selected)
            collected=time.perf_counter()
            output=commit_batch(qid,bid,lambda c:stock(c,rows))
            if output is not None:
                record(name,qid,bid,started,perf,output_count=output,
                       subscription_ms=(planned-perf)*1000,collect_ms=(collected-planned)*1000,
                       postgres_ms=(time.perf_counter()-collected)*1000)
        except Exception as exc:
            record(name,qid,bid,started,perf,status='FAILED',error=type(exc).__name__)
            raise
    reader=s.readStream.format('delta')
    if direct_quotes and flag('V6_ARROW_STOCK_BARS'):
        reader=reader.option('maxFilesPerTrigger',32).option('maxBytesPerTrigger','64m')
    stream=(reader.load(str(source)).writeStream.queryName(name)
        .foreachBatch(process).outputMode('append').option('checkpointLocation',str(DATA/'checkpoints'/name))
        .trigger(processingTime=os.getenv('SERVING_TRIGGER','2')+' seconds').start())
    if direct_quotes:
        threading.Thread(target=follow_stock_quotes,args=(source,stream),name='silver-stock-quotes',daemon=True).start()
    return stream
def aggregate_stock_bars(rows):
    """One pass over committed Silver rows; retain additive per-minute counts."""
    bars = {}
    for row in rows:
        if row['control'] is not False:
            continue
        at = row['event_time']
        if at is None:
            continue
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        at = at.astimezone(timezone.utc)
        minute = at.replace(second=0, microsecond=0)
        key = (row['symbol'], minute)
        price = row['price']
        ident = (at, row['event_id'])
        last = SimpleNamespace(**{k: row[k] for k in
                               ('event_id','fetched_at','price','source','volume','mode')},
                               event_time=at)
        trade_volume = row['volume'] if row['volume_kind'] == 'trade' else None
        if key not in bars:
            bars[key] = SimpleNamespace(
                symbol=row['symbol'], bar=SimpleNamespace(start=minute,end=minute+timedelta(minutes=1)),
                open=price, close=price, low=price, high=price, tick_count=1,
                first_event_time=at,last_event_time=at,volume=trade_volume,
                last=last, first_key=ident, last_key=ident)
            continue
        bar = bars[key]
        bar.tick_count += 1
        bar.low = min(bar.low, price)
        bar.high = max(bar.high, price)
        if ident < bar.first_key:
            bar.first_key, bar.first_event_time, bar.open = ident, at, price
        if ident > bar.last_key:
            bar.last_key, bar.last_event_time, bar.close, bar.last = ident, at, price, last
        if trade_volume is not None:
            bar.volume = (bar.volume or 0) + trade_volume
    return [bars[key] for key in sorted(bars)]


def stock_rows_arrow(batch):
    # One narrow Spark read, no second distributed aggregation/shuffle.
    # The same PostgreSQL serving_commits transaction guards additive bars.
    columns = ('symbol','event_id','event_time','fetched_at','price','source',
               'volume','volume_kind','mode','control')
    batches = batch.where('NOT control').select(*columns)._collect_as_arrow()
    return aggregate_stock_bars(row for chunk in batches for row in chunk.to_pylist())


def stock_rows(batch, selected=()):
    df=batch.where('NOT control').withColumn('bar',F.window('event_time','1 minute'))
    metrics=[
        F.min_by('price','event_time').alias('open'),F.max_by('price','event_time').alias('close'),
        F.min('price').alias('low'),F.max('price').alias('high'),F.count('*').alias('tick_count'),
        F.min('event_time').alias('first_event_time'),F.max('event_time').alias('last_event_time'),
        F.sum(F.when(F.col('volume_kind')=='trade',F.col('volume'))).alias('volume'),
        F.max_by(F.struct('event_id','event_time','fetched_at','price','source','volume','mode'),
                 F.struct('event_time','event_id')).alias('last'),
    ]
    if selected:
        samples=F.when(F.col('symbol').isin(list(selected)) &
                       (F.col('event_time')>=F.current_timestamp()-F.expr('interval 8 minutes')),
                       F.struct('event_time','price'))
        metrics.append(F.collect_list(samples).alias('recent_samples'))
    return df.groupBy('symbol','bar').agg(*metrics).collect()


def leased_symbols(c):
    return [row['symbol'] for row in c.execute(
        'SELECT symbol FROM subscriptions WHERE active AND lease_until>now() ORDER BY requested_at DESC LIMIT 16')]


def write_latest(cur, rows):
    cur.executemany("""INSERT INTO latest_market(symbol,event_id,event_time,fetched_at,price,volume,source,mode,processed_at)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,statement_timestamp()) ON CONFLICT(symbol) DO UPDATE SET event_id=excluded.event_id,
        event_time=excluded.event_time,fetched_at=excluded.fetched_at,price=excluded.price,volume=excluded.volume,
        source=excluded.source,mode=excluded.mode,processed_at=excluded.processed_at
        WHERE (excluded.event_time,excluded.event_id)>(latest_market.event_time,latest_market.event_id)
           OR ((excluded.event_time,excluded.event_id)=(latest_market.event_time,latest_market.event_id)
               AND latest_market.processed_at IS NULL)""",rows)


def write_samples(cur, samples):
    cur.executemany("""INSERT INTO market_samples VALUES(%s,%s,%s,%s)
        ON CONFLICT(symbol,sample_at) DO UPDATE SET event_time=excluded.event_time,price=excluded.price
        WHERE excluded.event_time>=market_samples.event_time""",
        [(symbol,second,at,price) for (symbol,second),(at,price) in sorted(samples.items())])


def stock_quote_rows(source, commit, selected, since):
    """Sample only committed Silver adds. Spark's INT96 wall representation uses UTC."""
    from urllib.parse import unquote
    import pyarrow.parquet as parquet

    fields=('symbol','event_id','event_time','fetched_at','price','volume','source','mode','control')
    def records():
        for line in commit.read_text().splitlines():
            add=json.loads(line).get('add')
            if add and add.get('dataChange',True):
                yield from parquet.ParquetFile(source/unquote(add['path'])).read(columns=fields).to_pylist()
    return quote_rows_from_records(records(), selected, since)


def quote_rows_from_records(rows, selected, since):
    """Reuse already-read committed rows rather than re-reading Parquet."""
    fields=('symbol','event_id','event_time','fetched_at','price','volume','source','mode','control')
    latest, samples = {}, {}
    for original in rows:
        row=dict(original)
        if row['control'] or not row['symbol']:
            continue
        for field in ('event_time','fetched_at'):
            value=row[field]
            row[field]=value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
        at=row['event_time']
        if at<since:
            continue
        symbol=row['symbol']
        prior=latest.get(symbol)
        if prior is None or (at,row['event_id'])>(prior['event_time'],prior['event_id']):
            latest[symbol]=row
        if symbol in selected:
            key=(symbol,at.replace(microsecond=0))
            if key not in samples or (at,row['event_id'])>samples[key][:2]:
                samples[key]=(at,row['event_id'],row['price'])
    quotes=[tuple(latest[symbol][field] for field in fields[:-1]) for symbol in sorted(latest)]
    return quotes, {key:(at,price) for key,(at,_,price) in samples.items()}


def follow_stock_quotes(source, stream):
    # The cancellable Spark projection remains responsible for durable bar totals.
    # This idempotent materialization can replay recent commits independently.
    log=source/'_delta_log'
    position=DATA/'checkpoints'/'serving_stock_quotes'/'next_version'
    position.parent.mkdir(parents=True,exist_ok=True)
    if position.exists():
        next_version=int(position.read_text())
    else:
        versions=(int(path.stem) for path in log.glob('*.json') if path.stem.isdigit())
        next_version=max(versions,default=0)
    while True:
        try:
            if not stream.isActive:
                return
        except Py4JError:
            return
        commit=log/f'{next_version:020d}.json'
        if not commit.exists():
            time.sleep(.5)
            continue
        started,perf=now(),time.perf_counter()
        try:
            with connect() as c:
                selected=set(leased_symbols(c))
                quotes,samples=stock_quote_rows(source,commit,selected,started-timedelta(minutes=8))
                with c.cursor() as cur:
                    write_latest(cur,quotes)
                    write_samples(cur,samples)
            if quotes:
                record('serving_stock_quotes','committed_silver',int(commit.stem),started,perf,
                       output_count=len(quotes),sample_seconds=len(samples),
                       newest_price_age_ms=(now()-max(row[2] for row in quotes)).total_seconds()*1000)
            next_position=position.with_suffix('.tmp')
            next_position.write_text(str(next_version+1))
            next_position.replace(position)
            next_version+=1
        except Exception:
            LOG.exception('Retrying stock quote projection for Delta version %s',commit.stem)
            time.sleep(2)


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
        write_latest(cur,sorted(
            (r.symbol,r.last.event_id,timestamp(r.last.event_time),timestamp(r.last.fetched_at),r.last.price,
             r.last.volume,r.last.source,r.last.mode) for r in rows))
        # Keep each selected symbol's latest processed tick per second,
        # plus the existing batch sample for all other symbols.
        samples={}
        for row in rows:
            for tick in (*getattr(row,'recent_samples',()),row.last):
                at=timestamp(tick.event_time)
                key=(row.symbol,at.replace(microsecond=0))
                if key not in samples or at >= samples[key][0]:
                    samples[key]=(at,tick.price)
        write_samples(cur,samples)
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
    if vals:
        with c.cursor() as cur:
            cur.executemany("""INSERT INTO news_silver_commits(symbol,article_id)
                VALUES(%s,%s) ON CONFLICT DO NOTHING""",[(v[1],v[0]) for v in vals])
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
        ('news',DATA/'silver'/'news',"outcome='CANONICAL' AND reason IN ('PUBLISHER_VERIFIED','RSS_REPORTED')"),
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
                latest_end=max((timestamp(row.window_end) for row in items if row.window_end is not None),default=None)
                record('serving_'+kind,qid,bid,started,perf,output_count=len(items),combined_projection=True,
                       end_to_projection_ms=(now()-latest_end).total_seconds()*1000 if latest_end else None)
        except Exception as exc:
            record(name,qid,bid,started,perf,status='FAILED',error=type(exc).__name__)
            raise
    return (union.writeStream.queryName(name).foreachBatch(process).outputMode('append')
        .option('checkpointLocation',str(DATA/'checkpoints'/name))
        .trigger(processingTime=os.getenv('NEWS_GOLD_SERVING_TRIGGER','3')+' seconds').start())

def all_queries(s):
    return [start_stock(s),combined(s)]

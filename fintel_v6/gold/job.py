"""Two independent watermarked window aggregations, then a true stream-stream join.
Avoid raw tick x article multiplication, which biases counts and sentiment.
"""
import json,os
from pyspark.sql import functions as F
from ..common.settings import DATA
from ..common.spark import ensure,delta_sink
def market_windows(stream):
    return (stream.withWatermark('event_time','10 minutes')
        .groupBy('symbol',F.window('event_time','5 minutes','1 minute').alias('w'))
        .agg(F.min_by('price','event_time').alias('open'),F.max_by('price','event_time').alias('close'),
             F.max('price').alias('high'),F.min('price').alias('low'),F.count('price').alias('tick_count'),
             F.sum(F.when(F.col('volume_kind')=='trade',F.col('volume'))).alias('volume'),
             F.stddev_pop('price').alias('volatility'))
        .select('symbol',F.col('w.start').alias('window_start'),F.col('w.end').alias('window_end'),
            'open','high','low','close','tick_count','volume','volatility'))
def news_windows(stream):
    # Historical discovery/backfill is preserved in Silver/serving, not injected into live windows.
    d=stream.where("outcome='CLOCK' OR (outcome='CANONICAL' AND reason IN ('PUBLISHER_VERIFIED','RSS_REPORTED') AND NOT historical)")
    return (d.withWatermark('published_at','10 minutes')
        .withColumn('w',F.window('published_at','5 minutes','1 minute'))
        .groupBy('symbol','w')
        .agg(F.count('score').alias('news_count'),F.avg('score').alias('avg_sentiment'),
             *[F.sum(F.when(F.col('sentiment')==label,1).otherwise(0)).cast('long').alias(label+'_count') for label in ('positive','negative','neutral')])
        .select('symbol',F.col('w.start').alias('window_start'),F.col('w.end').alias('window_end'),
            'news_count','avg_sentiment','positive_count','negative_count','neutral_count'))
def joined(stock,news):
    a=stock.withWatermark('window_end','10 minutes').alias('s')
    b=news.withWatermark('window_end','10 minutes').alias('n')
    # Both inputs are streaming Delta sources. Equality includes event-time
    # watermark columns so Spark can evict the join state.
    return (a.join(b,(F.col('s.symbol')==F.col('n.symbol'))&(F.col('s.window_start')==F.col('n.window_start'))&
             (F.col('s.window_end')==F.col('n.window_end')),'inner')
        .select('s.*','n.news_count','n.avg_sentiment','n.positive_count','n.negative_count','n.neutral_count')
        .withColumn('price_change_pct',F.when(F.col('open')>0,100*(F.col('close')/F.col('open')-1))))

def check_join_state(stock_schema,news_schema):
    """Compare Spark 3.5 join-state layouts independently of inferred nullability."""
    state=DATA/'checkpoints'/'gold_join'/'state'/'0'/'0'
    key=[('field0','string'),('field1','timestamp'),('field2','timestamp')]
    found=False
    for side,schema in (('left',stock_schema),('right',news_schema)):
        values=[(field.name,field.dataType.typeName()) for field in schema]
        for store,expected in (
            ('keyToNumValues',(key,[('value','long')])),
            ('keyWithIndexToValue',(key+[('index','long')],values+[('matched','boolean')]))):
            path=state/(side+'-'+store)/'_metadata'/'schema'
            if not path.exists():
                continue
            with path.open('rb') as checkpoint:
                def read_utf():
                    size=int.from_bytes(checkpoint.read(2),'big')
                    return checkpoint.read(size)
                if read_utf()!=b'v2':
                    raise ValueError(f'Unsupported Gold join state schema at {path}')
                for layout in expected:
                    chunks=int.from_bytes(checkpoint.read(4),'big')
                    stored=json.loads(b''.join(read_utf() for _ in range(chunks)))
                    if [(field['name'],field['type']) for field in stored['fields']]!=layout:
                        raise ValueError(f'Gold join state column layout changed at {path}')
            found=True
    return found

def start(s):
    trigger=os.getenv('GOLD_TRIGGER_SECONDS','5')+' seconds'
    def source(kind):
        reader=s.readStream.format('delta')
        cap=os.getenv('GOLD_'+kind.upper()+'_MAX_FILES')
        if cap: reader=reader.option('maxFilesPerTrigger',str(max(1,int(cap))))
        return reader.load(str(DATA/'silver'/kind))
    stock=market_windows(source('stock'))
    news=news_windows(source('news'))
    sp=DATA/'gold'/'stock'; np=DATA/'gold'/'news'; jp=DATA/'gold'/'joined'
    ensure(s,sp,stock.schema); ensure(s,np,news.schema)
    result=[delta_sink(stock,'gold_stock',sp,trigger),delta_sink(news,'gold_news',np,trigger)]
    # Spark 3.5 may infer different nullability when reopening an identical
    # Delta join. For existing state, verify the column layout and scope the
    # nullability workaround to this query's separate Spark SQL session.
    join_session=s.newSession()
    if check_join_state(stock.schema,news.schema):
        join_session.conf.set('spark.sql.streaming.stateStore.stateSchemaCheck','false')
    join=joined(join_session.readStream.format('delta').load(str(sp)),
                join_session.readStream.format('delta').load(str(np)))
    ensure(s,jp,join.schema)
    result.append(delta_sink(join,'gold_join',jp,trigger))
    return result

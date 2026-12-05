"""Two independent watermarked window aggregations, then a true stream-stream join.
Avoid raw tick x article multiplication, which biases counts and sentiment.
"""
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
    d=stream.where("outcome='CLOCK' OR (outcome='CANONICAL' AND NOT historical)")
    return (d.withWatermark('published_at','10 minutes')
        .groupBy('symbol',F.window('published_at','5 minutes','1 minute').alias('w'))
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
def start(s):
    stock=market_windows(s.readStream.format('delta').load(str(DATA/'silver'/'stock')))
    news=news_windows(s.readStream.format('delta').load(str(DATA/'silver'/'news')))
    sp=DATA/'gold'/'stock'; np=DATA/'gold'/'news'; jp=DATA/'gold'/'joined'
    ensure(s,sp,stock.schema); ensure(s,np,news.schema)
    result=[delta_sink(stock,'gold_stock',sp,'5 seconds'),delta_sink(news,'gold_news',np,'5 seconds')]
    join=joined(s.readStream.format('delta').load(str(sp)),s.readStream.format('delta').load(str(np)))
    ensure(s,jp,join.schema)
    result.append(delta_sink(join,'gold_join',jp,'5 seconds'))
    return result

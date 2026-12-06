"""Read the open Gold window from incremental Silver-derived PostgreSQL state."""
from ..common.db import query

PROVISIONAL_SQL = """
WITH bounds AS (
    SELECT date_trunc('minute',%s::timestamptz)+interval '1 minute' AS window_end,
           %s::timestamptz AS as_of
), prices AS (
    SELECT b.* FROM market_bars b CROSS JOIN bounds w
    WHERE b.symbol=%s AND b.bar_start>=w.window_end-interval '5 minutes'
      AND b.bar_start<w.window_end AND b.last_event_time<=w.as_of
), price AS (
    SELECT coalesce(sum(tick_count),0) AS ticks,
           (array_agg(open ORDER BY bar_start))[1] AS open,
           (array_agg(close ORDER BY bar_start DESC))[1] AS close,
           max(last_event_time) AS price_time
    FROM prices
), sentiment AS (
    SELECT count(*) AS articles,avg(n.score) AS mean_sentiment,max(n.available_at) AS news_available_at
    FROM classified_news n CROSS JOIN bounds w
    WHERE n.symbol=%s AND n.published_at>=w.window_end-interval '5 minutes'
      AND n.published_at<w.window_end AND n.published_at<=w.as_of
      AND coalesce(n.verified_at,n.discovered_at)<=w.as_of AND n.processed_at<=w.as_of AND n.available_at<=w.as_of
      AND coalesce(n.verified_at,n.discovered_at)<=n.published_at+interval '10 minutes'
)
SELECT w.window_end-interval '5 minutes' AS window_start,w.window_end,w.as_of,
       price.ticks,price.price_time,sentiment.articles,sentiment.mean_sentiment,
       sentiment.news_available_at,100*(price.close/nullif(price.open,0)-1) AS return_pct
FROM bounds w CROSS JOIN price CROSS JOIN sentiment
"""


def current(symbol, as_of):
    """Live snapshot only. Bar revisions are current materialized state."""
    return query(PROVISIONAL_SQL, (as_of, as_of, symbol, symbol))[0]

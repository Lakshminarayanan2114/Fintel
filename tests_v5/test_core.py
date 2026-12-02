from datetime import datetime
import pytest
from fintel_v5.core import stock_event, validate_stock, stable_id, freshness, marker_price
from fintel_v5.settings import parse_time, session_open
from fintel_v5.validation import validate_news

def test_ist_round_trip():
    assert parse_time('2025-02-03T04:30:00Z').isoformat()=='2025-02-03T10:00:00+05:30'
    with pytest.raises(ValueError): parse_time('2025-02-03T10:00:00')

def test_identity_backfill_overlap():
    args=('TCS','2025-02-03T10:00:00+05:30',3500,'Yahoo Finance')
    old=stock_event(*args,'history','2025-02-04T10:00:00+05:30')
    live=stock_event(*args,'live','2025-02-03T10:01:00+05:30')
    assert old['event_id']==live['event_id']
    assert validate_stock(live)==live
    with pytest.raises(ValueError): validate_stock({**live,'price':float('nan')})

def test_time_alignment_never_carries_yesterday():
    prices=[('2025-02-03T10:00:00+05:30',3500)]
    assert marker_price(prices,'2025-02-03T10:01:00+05:30')==3500
    assert marker_price(prices,'2025-02-03T10:05:00+05:30') is None
    assert marker_price(prices,'2025-02-04T10:01:00+05:30') is None
    assert marker_price(prices,'2025-02-03T09:59:00+05:30') is None

def test_freshness():
    assert freshness('2025-02-03T10:00:00+05:30','2025-02-04T10:01:00+05:30','2025-02-04T10:02:00+05:30')=='historical'
    assert freshness('2025-02-03T10:00:00+05:30','2025-02-03T10:01:00+05:30','2025-02-03T10:02:00+05:30')=='fresh'
    assert freshness('2025-02-03T10:00:00+05:30','2025-02-03T10:03:00+05:30','2025-02-03T10:02:00+05:30')=='unavailable'

def test_news_preserves_all_company_mappings():
    url='https://example.invalid/news'
    d=dict(kind='news',article_id=stable_id('rss',url),headline='TCS and Infosys major contract',url=url,published_at='2025-02-03T10:00:00+05:30',fetched_at='2025-02-03T10:02:00+05:30',symbols=['TCS','INFY','TCS'])
    assert validate_news(d)['symbols']==['INFY','TCS']
    with pytest.raises(ValueError): validate_news({**d,'published_at':'2025-02-04T10:00:00+05:30'})

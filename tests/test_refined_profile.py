"""Refined-profile regression tests; no broker or external requests."""
from datetime import timedelta
import pytest
from fintel_v6.common.settings import now
from fintel_v6.common.news import relevant
from fintel_v6.silver.news_decisions import validate
from fintel_v6.audit import summary

def rss():
    t=now()
    return dict(article_id='test-only',symbol='TCS',headline='TCS Q2 earnings beat estimates',
        publisher='Reuters',publisher_url='https://www.reuters.com',
        url='https://news.google.com/rss/articles/test',rss_query='"Tata Consultancy Services" when:7d',
        published_at=(t-timedelta(minutes=1)).isoformat(),fetched_at=t.isoformat())

def test_retained_rss_requires_explicit_profile(monkeypatch):
    monkeypatch.setenv('V6_RSS_DIRECT','true')
    monkeypatch.setenv('V6_RSS_REVALIDATE_RAW','false')
    assert validate(rss(),['TCS','Tata Consultancy Services'])['outcome']=='PENDING_VERIFICATION'
    monkeypatch.setenv('V6_RSS_REVALIDATE_RAW','true')
    row=validate(rss(),['TCS','Tata Consultancy Services'])
    assert row['reason']=='RSS_REPORTED'
    assert row['historical'] is False

def test_retained_rss_does_not_accept_irrelevant_or_bad_source(monkeypatch):
    monkeypatch.setenv('V6_RSS_DIRECT','true')
    monkeypatch.setenv('V6_RSS_REVALIDATE_RAW','true')
    event=rss()
    event['headline']='An unrelated match'
    with pytest.raises(ValueError):validate(event,['TCS'])
    event=rss()
    event['publisher_url']='https://www.facebook.com'
    with pytest.raises(ValueError):validate(event,['TCS'])
    assert not relevant('TCS attended the event',['TCS'])

def test_empty_stages_are_explicit(monkeypatch):
    monkeypatch.setattr(summary,'query',lambda *a,**k:[])
    rows=summary.summarize('test')
    assert all(r['batches']==0 and r['status']=='NO BATCH RECORDED' for r in rows)
    assert 'gold_join' in {r['stage'] for r in rows}

def test_slow_log_records_completion_without_treating_producer_interval_as_sla(monkeypatch):
    events=[]
    class Log:
        def __init__(self,name):self.name=name
        def info(self,value):events.append((self.name,value))
    monkeypatch.setattr(summary,'logger',lambda n:Log(n))
    t=now().isoformat()
    row=dict(stage='silver_news_trigger',status='SUCCESS',input_count=10,duration_ms=2300,
             started_at=t,completed_at=t)
    summary.write_batch(row)
    assert [name for name,_ in events]==['LAYER_PERFORMANCE.log','SLOW_BATCHES.log']
    assert 'completed_at_ist' in events[1][1]
    events.clear()
    summary.write_batch(dict(row,stage='producer_stock',duration_ms=5000))
    assert [name for name,_ in events]==['LAYER_PERFORMANCE.log']

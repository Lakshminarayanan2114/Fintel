import numpy as np
from datetime import datetime,timezone
from fintel_v6.common.news import source_policy,clean
from fintel_v6.common.providers import Simulator,observation
from fintel_v6.common.nse import rows
from fintel_v6.silver.index import financial_signature,SemanticIndex
def test_source_policy():
    assert source_policy('https://www.facebook.com/x','https://news.google.com/x','Fake')=='blocked'
    assert source_policy('https://www.reuters.com','https://news.google.com/x','Reuters')=='trusted'
    assert source_policy('https://reuters.com.evil.test','https://news.google.com/x','Reuters')=='unverified'
def test_clean():
    assert clean('<b>TCS</b> &amp; news')=='TCS & news'
def test_registry_csv():
    assert rows('SYMBOL, NAME OF COMPANY\nTCS,Tata Consultancy Services\n')[0]['NAME OF COMPANY']=='Tata Consultancy Services'
def test_gbm():
    a=Simulator({'open':100,'close':101},42); b=Simulator({'open':100,'close':101},42)
    t=datetime(2026,12,1,tzinfo=timezone.utc)
    events=[a.next('TCS','run',i,t) for i in range(100)]
    assert events==[b.next('TCS','run',i,t) for i in range(100)]
    assert len({r['event_id'] for r in events})==100
    assert len({r['price'] for r in events})>1
    assert all(r['price']>0 and r['volume']>0 and r['mode']=='sim' for r in events)
def test_snapshot_id():
    a=observation('TCS',101,'Yahoo','2026-12-01T10:00:00+00:00')
    b=observation('TCS',101,'Yahoo','2026-12-01T10:00:00+00:00')
    assert a['event_id']==b['event_id']
def test_fact_guard():
    assert financial_signature('invests 500 crore')!=financial_signature('invests 700 crore')
    assert financial_signature('invests 500 crore')!=financial_signature('not investing 500 crore')
def test_exact_cosine():
    ix=SemanticIndex(); ix.enabled=True; t=datetime.now(timezone.utc)
    ix.add(dict(symbol='TCS',article_id='old',embedding=[1.,0.],text='TCS invests 500 crore',published_at=t))
    found,score=ix.match('TCS',np.array([1.,0.],dtype='float32'),'TCS investment 500 crore',t)
    assert found['article_id']=='old' and score>.99
    assert ix.match('TCS',np.array([1.,0.],dtype='float32'),'TCS cancels 700 crore',t)[0] is None


def test_expanded_news_domains():
    for domain in ('newsable.asianetnews.com','indiashippingnews.com','psuwatch.com','lokmattimes.com','timesofindia.indiatimes.com'):
        assert source_policy('https://'+domain,'https://news.google.com/rss/x','Publisher')=='trusted'
        assert source_policy('https://'+domain+'.evil.test','https://news.google.com/rss/x','Publisher')=='unverified'
    assert source_policy('https://upstox.com','https://news.google.com/rss/x','Upstox')=='unverified'
    assert source_policy('https://www.reddit.com/x','https://news.google.com/rss/x','Reuters')=='blocked'


def test_preview_news_is_source_and_relevance_screened():
    from fintel_v6.common.preview import eligible_news
    e=dict(headline='TCS reports profits',raw_text='',publisher='Reuters',publisher_url='https://reuters.com',url='https://news.google.com/rss/articles/x',published_at='2026-12-01T10:00:00+00:00',fetched_at='2026-12-01T10:01:00+00:00')
    assert eligible_news(e,['TCS'])
    assert not eligible_news(e,['RELIANCE'])
    assert not eligible_news(dict(e,publisher_url='https://reddit.com'),['TCS'])
    assert not eligible_news(dict(e,url='javascript:bad'),['TCS'])


def test_news_discovery_policy_and_query():
    from fintel_v6.common.news import discovery_status,search_phrase
    e=dict(headline='Reliance Industries announces results',publisher='Example',publisher_url='https://example.com',url='https://news.google.com/rss/articles/x',published_at='2026-12-01T10:00:00+00:00',fetched_at='2026-12-01T10:01:00+00:00')
    assert search_phrase('Reliance Industries Limited','RELIANCE')=='"Reliance Industries" when:7d'
    assert discovery_status(e,['Reliance Industries Limited'])=='UNVERIFIED_SOURCE'
    assert discovery_status(dict(e,publisher_url='https://reuters.com'),['Reliance Industries Limited'])=='TRUSTED_PENDING'
    assert discovery_status(dict(e,publisher_url='https://reddit.com'),['Reliance Industries Limited']) is None
    assert discovery_status(e,['TCS']) is None


def test_kafka_backlog_uses_offsets_after_consumption():
    from fintel_v6.audit.progress import kafka_backlog
    source=dict(description='KafkaV2[Subscribe[stocks]]',endOffset={'stocks':{'0':12,'1':8}},
                latestOffset='{"stocks":{"0":20,"1":8}}')
    assert kafka_backlog([source])==8
    assert kafka_backlog([dict(source,latestOffset=None)]) is None


def test_inline_pandas_udf_skips_noncanonical_rows(monkeypatch):
    import pandas as pd
    from fintel_v6.silver import models
    def predict(texts):
        assert texts==['Stock rises']
        return [dict(sentiment='positive',positive=.8,negative=.1,neutral=.1,score=.7)]
    monkeypatch.setattr(models,'finbert',predict)
    out=models.classify.func(pd.Series([None,'Stock rises',None]))
    assert out.iloc[1]['score']==.7
    assert out.iloc[[0,2]].isna().all().all()

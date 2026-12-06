from datetime import timedelta
import pytest
from fintel_v6.common.settings import now
from fintel_v6.silver.news_decisions import validate

def event():
    return dict(article_id='rss-test',symbol='ARVIND',headline='Arvind Limited appoints new COO',
        publisher='Financial news',publisher_url='https://example.com',
        url='https://news.google.com/rss/articles/test',published_at=(now()-timedelta(minutes=2)).isoformat(),
        fetched_at=now().isoformat(),delivery_variant='rss_reported')

def test_rss_opt_in(monkeypatch):
    monkeypatch.setenv('V6_RSS_DIRECT','true')
    r=validate(event(),['ARVIND','Arvind Limited'])
    assert r['reason']=='RSS_REPORTED'
    assert r['published_at']==r['rss_published_at']
    assert not r['historical']

def test_rss_opt_out(monkeypatch):
    monkeypatch.setenv('V6_RSS_DIRECT','false')
    assert validate(event(),['ARVIND','Arvind Limited'])['outcome']=='PENDING_VERIFICATION'

def test_rss_wrong_company(monkeypatch):
    monkeypatch.setenv('V6_RSS_DIRECT','true')
    e=event(); e['headline']='Arvind Swamy stars in film'
    with pytest.raises(ValueError):
        validate(e,['ARVIND','Arvind Limited'])

def test_rss_future_date(monkeypatch):
    monkeypatch.setenv('V6_RSS_DIRECT','true')
    e=event(); e['published_at']=(now()+timedelta(days=1)).isoformat()
    with pytest.raises(ValueError):
        validate(e,['ARVIND','Arvind Limited'])

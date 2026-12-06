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


def test_urgent_rss_keeps_company_results_when_ticker_query_fails(monkeypatch):
    from fintel_v6.common import news

    phrases = []

    def fetch_query(symbol, phrase):
        phrases.append(phrase)
        if phrase == '"TESTFIN" shares when:7d':
            raise news.requests.Timeout()
        return [{'symbol': symbol}]

    monkeypatch.setattr(news, 'fetch_query', fetch_query)
    assert news.fetch({'symbol': 'TESTFIN', 'name': 'Test Finance Limited'}, urgent=True) == [
        {'symbol': 'TESTFIN'}
    ]
    assert set(phrases) == {'"Test Finance" when:7d', '"TESTFIN" shares when:7d'}
    assert news.relevant('Test-Finance raises its guidance', ['Test Finance Limited'])


def test_priority_outbox_keeps_raw_rows_and_interleaves_symbols(monkeypatch, tmp_path):
    from fintel_v6.common import outbox

    monkeypatch.setattr(outbox, 'DATA', tmp_path)
    box = outbox.Outbox('news')
    events = [
        {'kind': 'news', 'symbol': symbol, 'article_id': str(i), 'fetched_at': '2026-12-01T10:00:00Z'}
        for i, symbol in enumerate(('FIRST', 'FIRST', 'SECOND', 'THIRD'))
    ]
    box.put('isolated-news', events, urgent=events[:3])
    first_pass = box.priority_batch()
    assert [symbol for _, symbol, _ in first_pass] == ['FIRST', 'SECOND']
    box.finish_priority([ident for ident, _, _ in first_pass])
    assert [symbol for _, symbol, _ in box.priority_batch()] == ['FIRST']
    with box.db() as connection:
        assert connection.execute('SELECT count(*) FROM pending').fetchone()[0] == len(events)


def test_priority_rss_delivers_completed_query_while_other_query_is_pending(monkeypatch):
    from threading import Event
    from fintel_v6.common import news

    first_delivered = Event()
    delivered = []

    def fetch_query(symbol, phrase):
        if phrase == '"TESTFIN" shares when:7d':
            assert first_delivered.wait(timeout=2)
        return [phrase]

    def receive(entries):
        delivered.extend(entries)
        first_delivered.set()

    monkeypatch.setattr(news, 'fetch_query', fetch_query)
    entries = news.fetch({'symbol': 'TESTFIN', 'name': 'Test Finance Limited'},
                         urgent=True, on_entries=receive)
    assert entries == delivered == ['"Test Finance" when:7d', '"TESTFIN" shares when:7d']


def test_outbox_wait_timeout_does_not_resend_an_unresolved_record(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from fintel_v6.common import outbox

    class Future:
        waits = 0

        def get(self, timeout):
            self.waits += 1
            if self.waits == 1:
                raise outbox.KafkaError('acknowledgment still pending')

        def failed(self):
            return False

    monkeypatch.setattr(outbox, 'DATA', tmp_path)
    box = outbox.Outbox('stock')
    box.put('isolated-stock', [{'kind': 'stock', 'symbol': 'TESTFIN', 'publication_id': 'test-event'}])
    future = Future()
    sends = []

    def send(*args, **kwargs):
        sends.append(args)
        return future

    monkeypatch.setattr(outbox, 'KafkaProducer', lambda **_: SimpleNamespace(send=send, close=lambda **_: None))
    stop = SimpleNamespace(is_set=lambda: bool(sends) and future.waits >= 2, wait=lambda _: None)
    box.send_loop(stop)
    assert len(sends) == 1
    with box.db() as connection:
        assert connection.execute('SELECT count(*) FROM pending').fetchone()[0] == 0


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

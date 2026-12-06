import sqlite3
from contextlib import closing

from fintel_v6.common import outbox, verification
from fintel_v6.common.publisher_feeds import entries_for
from fintel_v6.common.settings import now


def test_verification_job_commits_with_raw_outbox_and_retains_terminal_reason(tmp_path, monkeypatch):
    monkeypatch.setattr(outbox, 'DATA', tmp_path)
    box=outbox.Outbox('news')
    raw=dict(kind='news',symbol='TESTFIN',article_id='rss-item',url='https://news.google.com/rss/articles/opaque',
             fetched_at=now().isoformat())
    box.put('isolated-news',[raw],verification=verification.jobs([raw],['Test Finance'],True))
    with closing(sqlite3.connect(box.path)) as conn:
        conn.row_factory=sqlite3.Row
        assert conn.execute('SELECT count(*) FROM pending').fetchone()[0]==1
        job=verification.claim(conn,True)
        assert job and verification.claim(conn,True) is None

        def opaque(*_):
            raise ValueError('Google News link has no public publisher target')

        monkeypatch.setattr(verification,'verify',opaque)
        monkeypatch.setattr(verification,'record',lambda *args, **kwargs:None)
        verification.verify_one(conn,job,box,'isolated-news')
        assert tuple(conn.execute("SELECT state,error,attempts FROM verification_jobs").fetchone())==(
            'TERMINAL','Google News link has no public publisher target',1)
    with closing(sqlite3.connect(box.path)) as conn:
        conn.row_factory=sqlite3.Row
        assert verification.claim(conn,False) is None


def test_direct_feed_preserves_original_link_and_requires_publisher_date_verification():
    url='https://www.business-standard.com/rss/companies-101.rss'
    row={'symbol':'TESTFIN','aliases':['TESTFIN','Test Finance']}
    def feed(*_):
        return 'Business Standard',(
            {'title':'Test Finance announces a dividend','link':'https://www.business-standard.com/news/test'},
            {'title':'Other company opens store','link':'https://www.business-standard.com/news/other'},
        )
    [target]=entries_for(row,url,read=feed)
    assert target['url']==target['original_url']
    assert target['published_at'] is None and 'verified_at' not in target


def test_exact_keys_canonicalize_tracking_urls_and_preserve_material_headline_facts():
    from fintel_v6.silver.news_decisions import exact_keys

    before=dict(text='DMART reaches 522 stores!',url='https://www.livemint.com/news/a?utm_source=rss',
                article_id='one')
    copy=dict(text='Dmart reaches 522 stores.',url='https://www.livemint.com/news/a',article_id='two')
    revised=dict(copy,text='DMART reaches 523 stores',url='https://www.livemint.com/news/b')
    assert set(exact_keys(before)) & set(exact_keys(copy)) == set(exact_keys(copy)[:2])
    assert exact_keys(revised)[0] != exact_keys(copy)[0]

from datetime import datetime, timezone

import pytest

from fintel_v6.common import publisher
from fintel_v6.common.settings import parse_time
from fintel_v6.silver.index import financial_signature

ALIASES = ['DMART', 'Avenue Supermarts Limited']
NOW = datetime(2026, 12, 6, 8, tzinfo=timezone.utc)


@pytest.fixture
def article(monkeypatch):
    monkeypatch.setattr(publisher, 'now', lambda: NOW)
    return dict(kind='news', symbol='DMART', article_id='dmart-522',
                headline='Avenue Supermarts reaches 522 stores', raw_text='Avenue Supermarts',
                publisher='Kalkine', url='https://news.google.com/rss/articles/fixture',
                published_at='2026-12-04T10:00:00+05:30', fetched_at='2026-12-06T13:00:00+05:30')


def page(original, published=None, modified=None, headline='Avenue Supermarts reaches 522 stores'):
    import json
    fields = {'@type': 'NewsArticle', 'headline': headline}
    if published:
        fields['datePublished'] = published
    if modified:
        fields['dateModified'] = modified
    return lambda _: (original, f'<script type="application/ld+json">{json.dumps(fields)}</script>')


def test_dmart_stale_rss_and_update_do_not_replace_publication(article):
    original = 'https://www.marketsmojo.com/first-bell/dmart'
    result = publisher.verify(article, ALIASES, page(original, '2026-11-14T09:00:00+05:30',
                                                     '2026-12-04T09:00:00+05:30'))
    assert result['published_at'] == article['published_at']
    assert result['publisher_published_at'] == '2026-11-14T03:30:00+00:00'
    assert result['publisher_modified_at'] == '2026-12-04T03:30:00+00:00'
    assert result['verified_at'] == NOW.isoformat()


def test_kalkine_can_be_verified_and_classified_by_category(article):
    original = 'https://kalkinemedia.com/in/news/dmart'
    result = publisher.verify(article, ALIASES, page(original, article['published_at']))
    assert result['original_url'] == original
    assert result['news_category'] == 'Corporate development'
    assert parse_time(result['publisher_published_at']) == parse_time(article['published_at'])


def test_missing_original_publication_remains_pending(article):
    from fintel_v6.silver.news_decisions import validate

    with pytest.raises(ValueError, match='publication date missing'):
        publisher.verify(article, ALIASES, page('https://kalkinemedia.com/in/news/dmart', modified=article['published_at']))
    assert validate(article, ALIASES)['outcome'] == 'PENDING_VERIFICATION'


def test_unavailable_or_unreviewed_publisher(article):
    def unavailable(_):
        raise TimeoutError('publisher unreachable')
    with pytest.raises(TimeoutError):
        publisher.verify(article, ALIASES, unavailable)
    with pytest.raises(ValueError, match='approval required'):
        publisher.verify(article, ALIASES, page('https://kalkinemedia.com.example.org/a', article['published_at']))


def test_structured_and_labelled_visible_dates():
    _, published, modified = publisher.extract("""
        <meta property="og:title" content="Avenue Supermarts opens a store">
        <meta property="article:modified_time" content="2026-12-05T11:00:00+05:30">
        <time class="article-published" datetime="2026-12-04T10:00:00+05:30">December 4</time>
    """, 'Asia/Kolkata', ALIASES)
    assert published == parse_time('2026-12-04T10:00:00+05:30')
    assert modified == parse_time('2026-12-05T11:00:00+05:30')


def test_weekend_holiday_and_regular_freshness(monkeypatch):
    monkeypatch.setenv('NSE_HOLIDAYS', '2026-12-08')
    for day, expected in ((6,72),(7,72),(8,72),(9,72),(10,24)):
        assert publisher.recent_limit(NOW.replace(day=day)) == expected


def test_news_types_and_distinct_store_totals():
    assert publisher.category('Brokerage sets a target price for DMART') == 'Stock recommendation'
    assert publisher.category('Analysts see a mixed outlook for DMART') == 'Analyst opinion'
    assert publisher.category('DMART reports quarterly results') == 'Financial results'
    assert publisher.category('DMART share price ticks higher') == 'Price commentary'
    assert financial_signature('Avenue Supermarts adds a store and reaches 522') != financial_signature(
        'Avenue Supermarts adds a store and reaches 523')


def test_consecutive_json_ld_objects_on_kalkine_page(article):
    html = '''<script type="application/ld+json">
        {"@type":"WebPage","name":"Avenue Supermarts"}
        {"@type":"LiveBlogPosting","headline":"Avenue Supermarts reaches 522 stores",
         "datePublished":"2026-12-03T17:45:00+05:30","dateModified":"2026-12-03T19:27:46+05:30"}
    </script>'''
    result = publisher.verify(article, ALIASES, lambda _: ('https://kalkinemedia.com/in/news/dmart',html))
    assert parse_time(result['publisher_published_at']) == parse_time('2026-12-03T17:45:00+05:30')
    assert parse_time(result['publisher_modified_at']) == parse_time('2026-12-03T19:27:46+05:30')


def test_rss_future_date_does_not_block_original_verification(article):
    from fintel_v6.common.news import discovery_status

    article.update(published_at='2026-12-07T10:00:00+05:30', publisher_url='https://kalkinemedia.com')
    assert discovery_status(article, ALIASES)
    result = publisher.verify(article, ALIASES, page('https://kalkinemedia.com/in/news/dmart',
                                                     '2026-12-04T10:00:00+05:30'))
    assert result['published_at'] != result['publisher_published_at']

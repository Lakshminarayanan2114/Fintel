"""Complement aggregator discovery using operator-reviewed public RSS/Atom feeds."""
import calendar
import json
import os
import time
from datetime import datetime, timezone
from functools import lru_cache

import feedparser

from .news import host, relevant, clean
from .providers import stable
from .publisher import approved, fetch_document
from .settings import now


def configured_feeds():
    urls=json.loads(os.getenv('NEWS_PUBLISHER_FEEDS','["https://www.livemint.com/rss/companies"]'))
    if (not isinstance(urls,list) or len(urls)>8
            or any(not isinstance(url,str) or not url.startswith('https://') or not approved(url) for url in urls)):
        raise ValueError('NEWS_PUBLISHER_FEEDS requires up to eight reviewed HTTPS URLs')
    return urls


@lru_cache(maxsize=32)
def read_feed(url, period):
    final, body=fetch_document(url,feed=True)
    parsed=feedparser.parse(body)
    if not parsed.version:
        raise ValueError('publisher feed is not RSS or Atom')
    origin=host(final)
    return parsed.feed.get('title') or origin, tuple(parsed.entries[:100])


def entries_for(row, url, read=read_feed):
    name, entries=read(url,int(time.monotonic()//120))
    events=[]
    stamp=now().isoformat()
    for item in entries:
        link=item.get('link','')
        headline=clean(item.get('title',''))
        if not link.startswith('https://') or not approved(link):
            continue
        if not relevant(headline,row['aliases']):
            continue
        published=item.get('published_parsed')
        events.append(dict(kind='news',symbol=row['symbol'],article_id=stable(link),headline=headline,
                           publisher=name,publisher_url=url,url=link,original_url=link,raw_text='',
                           published_at=datetime.fromtimestamp(calendar.timegm(published),timezone.utc).isoformat()
                           if published else None,fetched_at=stamp,control=False,discovery_source='publisher_feed'))
    return events
